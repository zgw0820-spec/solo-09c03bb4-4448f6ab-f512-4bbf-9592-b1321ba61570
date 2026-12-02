"""Route-release state machine for an xDS RDS control plane.

The control plane keeps these facts per proxy (identified by ``node.id``):

* which version it last **confirmed** (ACKed) for ``local_route``,
* the most recent version it **rejected** (NACKed) and why,
* which responses are still awaiting a receipt (ACK or NACK).

On top of the ordinary release stream it supports a **trial (canary)** flow:

* A trial names one target proxy, one candidate version and one complete route
  table.  At most one trial is active at a time and the candidate is offered
  **only** to its target proxy.
* While the trial is active, a reconnecting target is resent the *candidate*
  (not the official current table), so an in-flight trial survives reconnects.
* A candidate can be **promoted by version number** only when the target proxy
  ACKed that exact candidate on its *current* connection.  Promotion turns the
  candidate table into the official current release and fans it out to every
  other proxy.  A rejected or still-pending candidate cannot be promoted.
* Withdrawing a trial, or publishing a new official release while a trial is
  active, **invalidates** the trial.  Outstanding candidate receipts are
  dropped so a late ACK/NACK can never revive it, and the target proxy is
  offered the official table that is current at that moment.  An invalidated
  trial can never be promoted, even if receipts or actions interleave.

Design points the on-call queries depend on:

* A NACK never advances ``confirmed_version``; the proxy keeps its previous ACK.
* Every response carries a unique nonce and receipts are matched by
  (live connection, nonce).  A receipt that arrives late on an old connection
  can never find its nonce in the live connection's pending set, so it cannot
  change the reported confirmed/rejected versions.
* Each delivery gets a monotonically increasing **order token** at enqueue
  time.  The ACK guard uses these tokens rather than the release catalog
  sequence, which lets an explicit trial withdrawal legitimately move a proxy
  back to an older official table while still blocking genuinely stale
  out-of-order receipts.
* A proxy has at most ``max_pending_per_proxy`` unreceipted versions.  When the
  cap is hit, the oldest pending response is superseded.  Releases keep flowing
  to *other* proxies because each stream has its own mailbox and the shared
  state lock is only held for bookkeeping.
* Every release is a complete ``RouteConfiguration``.  A proxy that reconnects
  is sent the current version immediately and can skip every intermediate
  version; a stale receipt from the dead stream is ignored.

All public methods are thread-safe.
"""

from __future__ import annotations

import itertools
import threading
import time
from collections import OrderedDict, deque
from dataclasses import dataclass, field

from envoy.config.route.v3 import route_pb2

from . import routes

CONFIRMED = "confirmed"
REJECTED = "rejected"

# Delivery kinds tag every outstanding receipt so ACK/NACK bookkeeping can
# update the trial that owns a candidate delivery.
KIND_OFFICIAL = "official"
KIND_TRIAL = "trial"

# Trial lifecycle (validity of the candidate).
TRIAL_ACTIVE = "active"
TRIAL_PROMOTED = "promoted"
TRIAL_WITHDRAWN = "withdrawn"
TRIAL_SUPERSEDED = "superseded"  # preempted by a newer official release

# Latest candidate receipt outcome on the proxy's current connection.
DELIVERY_PENDING = "pending"
DELIVERY_CONFIRMED = "confirmed"
DELIVERY_REJECTED = "rejected"


@dataclass(frozen=True)
class VersionRecord:
    version: str
    table: dict
    seq: int = 0


@dataclass
class TrialRecord:
    """One canary trial: a candidate table offered to exactly one proxy."""

    trial_id: str
    proxy_id: str
    candidate_version: str
    table: dict
    status: str = TRIAL_ACTIVE
    delivery: str = DELIVERY_PENDING
    # Connection on which the latest candidate ACK was matched.  Promotion
    # requires this to equal the proxy's live connection id.
    confirmed_connection_id: int | None = None
    last_rejected_reason: str | None = None
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)
    confirmed_at: float | None = None
    rejected_at: float | None = None
    promoted_at: float | None = None
    withdrawn_at: float | None = None
    superseded_at: float | None = None
    superseded_by: str | None = None


@dataclass
class PendingReceipt:
    version: str
    nonce: str
    connection_id: int
    sent_at: float
    # Monotonic enqueue-order token used by the ACK regression guard.
    order_seq: int = 0
    kind: str = KIND_OFFICIAL
    trial_id: str | None = None


@dataclass
class ProxyState:
    proxy_id: str
    node: dict = field(default_factory=dict)
    confirmed_version: str | None = None
    confirmed_order_seq: int = -1
    confirmed_at: float | None = None
    last_rejected_version: str | None = None
    last_rejected_reason: str | None = None
    last_rejected_at: float | None = None
    # Outstanding receipts in send order: nonce -> PendingReceipt.
    pending: "OrderedDict[str, PendingReceipt]" = field(default_factory=OrderedDict)
    connection_id: int | None = None
    connected_at: float | None = None
    disconnected_at: float | None = None
    sent_count: int = 0
    ack_count: int = 0
    nack_count: int = 0
    superseded_count: int = 0
    ignored_receipts: int = 0

    def snapshot(self) -> dict:
        pending = list(self.pending.values())
        return {
            "proxy_id": self.proxy_id,
            "node": self.node,
            "confirmed_version": self.confirmed_version,
            "confirmed_at": self.confirmed_at,
            "last_rejected_version": self.last_rejected_version,
            "last_rejected_reason": self.last_rejected_reason,
            "last_rejected_at": self.last_rejected_at,
            "pending_count": len(pending),
            "pending_versions": [p.version for p in pending],
            "connected": self.connection_id is not None,
            "connection_id": self.connection_id,
            "connected_at": self.connected_at,
            "disconnected_at": self.disconnected_at,
            "sent_count": self.sent_count,
            "ack_count": self.ack_count,
            "nack_count": self.nack_count,
            "superseded_count": self.superseded_count,
            "ignored_receipts": self.ignored_receipts,
        }


@dataclass(frozen=True)
class Delivery:
    """A response a stream should write out."""

    version: str
    nonce: str
    config: route_pb2.RouteConfiguration


class Mailbox:
    """A single stream's outbound queue, decoupled from every other stream.

    The queue is bounded: an xDS response is a *complete* configuration, so a
    newer response strictly supersedes an older undelivered one.  Dropping the
    oldest queued response keeps a slow reader from growing memory without
    bound, and the newest state always survives.
    """

    def __init__(self, maxsize: int) -> None:
        self._items: deque[Delivery] = deque()
        self._maxsize = maxsize
        self._cond = threading.Condition()
        self._closed = False

    def put(self, item: Delivery) -> Delivery | None:
        """Enqueue ``item``; return the evicted oldest delivery, if any."""

        with self._cond:
            if self._closed:
                return item
            evicted = None
            if self._maxsize > 0 and len(self._items) >= self._maxsize:
                evicted = self._items.popleft()
            self._items.append(item)
            self._cond.notify()
            return evicted

    def get(self, timeout: float) -> Delivery | None:
        with self._cond:
            if not self._items and not self._closed:
                self._cond.wait_for(lambda: self._items or self._closed, timeout)
            if self._items:
                return self._items.popleft()
            return None

    def close(self) -> bool:
        with self._cond:
            if self._closed:
                return False
            self._closed = True
            self._items.clear()
            self._cond.notify_all()
            return True

    def remove(self, nonce: str) -> bool:
        """Drop an undelivered response by nonce. Returns ``True`` if removed."""

        with self._cond:
            for index, item in enumerate(self._items):
                if item.nonce == nonce:
                    del self._items[index]
                    return True
            return False

    @property
    def closed(self) -> bool:
        with self._cond:
            return self._closed


class RouteState:
    """Version catalog plus per-proxy ACK/NACK accounting and the trial slot."""

    def __init__(self, max_pending_per_proxy: int = 2) -> None:
        if max_pending_per_proxy < 1:
            raise ValueError("max_pending_per_proxy must be >= 1")
        self._max_pending = max_pending_per_proxy
        self._lock = threading.RLock()
        self._versions: "OrderedDict[str, VersionRecord]" = OrderedDict()
        self._current_version: str | None = None
        self._proxies: dict[str, ProxyState] = {}
        self._mailboxes: dict[int, Mailbox] = {}
        self._trials: "OrderedDict[str, TrialRecord]" = OrderedDict()
        self._active_trial_id: str | None = None
        self._conn_seq = itertools.count(1)
        self._version_seq = itertools.count(1)
        self._release_seq = itertools.count(1)
        self._nonce_seq = itertools.count(1)
        self._order_seq = itertools.count(1)
        self._trial_seq = itertools.count(1)

    @property
    def max_pending_per_proxy(self) -> int:
        return self._max_pending

    @property
    def active_trial_id(self) -> str | None:
        with self._lock:
            return self._active_trial_id

    # ---------------------------------------------------------------- publishing

    def publish(self, table: dict, version: str | None = None) -> VersionRecord:
        """Add a complete route table as a new official version and push it.

        ``table`` is validated first so a malformed table is reported to the
        HTTP caller without creating a version.

        Publishing while a trial is active **preempts** that trial: the
        candidate is invalidated and its target proxy receives this new official
        table together with every other proxy.
        """

        routes.build_route_config(table)  # raises on invalid proto-JSON
        with self._lock:
            if version is None:
                version = f"v{next(self._version_seq)}"
            if version in self._versions:
                raise ValueError(f"version {version!r} already exists")
            record = VersionRecord(
                version=version, table=table, seq=next(self._release_seq)
            )
            self._versions[version] = record
            self._current_version = version
            trial = self._active_trial_locked()
            if trial is not None:
                self._invalidate_trial_locked(
                    trial, TRIAL_SUPERSEDED, superseded_by=version
                )
            for proxy in self._proxies.values():
                self._offer_locked(proxy, record)
            return record

    def current_version(self) -> str | None:
        with self._lock:
            return self._current_version

    def current_record(self) -> VersionRecord | None:
        with self._lock:
            return self._current_locked()

    def all_versions(self) -> list[dict]:
        with self._lock:
            return [
                {
                    "version": record.version,
                    "table": record.table,
                    "current": record.version == self._current_version,
                }
                for record in self._versions.values()
            ]

    # ------------------------------------------------------------------ trials

    def create_trial(
        self, proxy_id: str, candidate_version: str, table: dict
    ) -> dict:
        """Open the single active trial: send ``candidate_version``/``table``
        only to ``proxy_id``.

        The table must already parse as a RouteConfiguration (the HTTP layer
        validates before calling; offering rebuilds it as a proto anyway).
        """

        routes.build_route_config(table)
        with self._lock:
            if self._active_trial_locked() is not None:
                active = self._active_trial_locked()
                raise ValueError(
                    f"trial {active.trial_id} for proxy {active.proxy_id!r} "
                    f"(candidate {active.candidate_version!r}) is still active; "
                    "promote or withdraw it before starting another trial"
                )
            if candidate_version in self._versions:
                raise ValueError(
                    f"candidate version {candidate_version!r} is already an "
                    "official release; pick a new candidate version number"
                )
            trial = TrialRecord(
                trial_id=f"trial-{next(self._trial_seq)}",
                proxy_id=proxy_id,
                candidate_version=candidate_version,
                table=table,
            )
            self._trials[trial.trial_id] = trial
            self._active_trial_id = trial.trial_id
            # Make the target visible even before its first stream connects;
            # open_connection will deliver the candidate on connect.
            proxy = self._get_or_create_proxy_locked(proxy_id, {})
            if proxy.connection_id is not None:
                self._offer_trial_locked(proxy, trial)
            return self._trial_view_locked(trial)

    def list_trials(self) -> list[dict]:
        with self._lock:
            return [self._trial_view_locked(t) for t in self._trials.values()]

    def active_trial_view(self) -> dict | None:
        with self._lock:
            trial = self._active_trial_locked()
            return self._trial_view_locked(trial) if trial is not None else None

    def active_trial_view_for_proxy(self, proxy_id: str) -> dict | None:
        """The active trial targeting ``proxy_id`` (for per-proxy queries)."""

        with self._lock:
            trial = self._active_trial_locked()
            if trial is None or trial.proxy_id != proxy_id:
                return None
            return self._trial_view_locked(trial)

    def promote_trial(self, candidate_version: str) -> dict:
        """Promote the active trial's candidate by version number.

        Succeeds only while the trial is active and its target has ACKed the
        candidate on the connection that is live right now.  On success the
        candidate table becomes the official current version and is fanned out
        to every proxy (the target already runs it).
        """

        with self._lock:
            active = self._active_trial_locked()
            if active is not None and active.candidate_version == candidate_version:
                trial = active
            else:
                # The requested version is not the live trial's candidate.  If
                # it names a terminal trial, report why it cannot be promoted
                # instead of pretending the version is unknown.
                historical = self._latest_trial_for_candidate_locked(
                    candidate_version
                )
                if historical is not None:
                    if historical.status == TRIAL_PROMOTED:
                        raise ValueError(
                            f"candidate {candidate_version!r} was already "
                            "promoted to the official release of that version"
                        )
                    raise ValueError(
                        f"trial {historical.trial_id} for candidate "
                        f"{candidate_version!r} is {historical.status}; an "
                        "invalidated candidate cannot be promoted"
                    )
                if active is not None:
                    raise KeyError(
                        "active trial is for candidate "
                        f"{active.candidate_version!r}, not {candidate_version!r}"
                    )
                raise KeyError(
                    f"no trial found for candidate {candidate_version!r}"
                )
            proxy = self._proxies.get(trial.proxy_id)
            if proxy is None or proxy.connection_id is None:
                raise ValueError(
                    f"trial proxy {trial.proxy_id!r} has no live connection; "
                    "the candidate must be confirmed on the current connection"
                )
            if (
                trial.delivery != DELIVERY_CONFIRMED
                or trial.confirmed_connection_id != proxy.connection_id
            ):
                if trial.delivery == DELIVERY_REJECTED:
                    reason = trial.last_rejected_reason or "no detail supplied"
                    raise ValueError(
                        f"candidate {candidate_version!r} was rejected by "
                        f"{trial.proxy_id!r}: {reason}; a rejected candidate "
                        "cannot be promoted"
                    )
                raise ValueError(
                    f"candidate {candidate_version!r} has not been confirmed by "
                    f"{trial.proxy_id!r} on its current connection yet; a "
                    "pending candidate cannot be promoted"
                )
            if candidate_version in self._versions:
                raise ValueError(
                    f"version {candidate_version!r} already exists as an "
                    "official release"
                )
            record = VersionRecord(
                version=candidate_version,
                table=trial.table,
                seq=next(self._release_seq),
            )
            self._versions[candidate_version] = record
            self._current_version = candidate_version
            trial.status = TRIAL_PROMOTED
            trial.promoted_at = time.time()
            trial.updated_at = trial.promoted_at
            self._active_trial_id = None
            # The target already ACKed this exact config on this connection;
            # _offer_locked's confirmed-version skip avoids a duplicate send.
            for other in self._proxies.values():
                self._offer_locked(other, record)
            return self._trial_view_locked(trial)

    def withdraw_trial(self, candidate_version: str | None = None) -> dict:
        """Withdraw the active trial (optionally matched by candidate version).

        The trial is invalidated, its outstanding candidate receipts are dropped
        and its target is sent the official table that is current now.
        """

        with self._lock:
            trial = self._active_trial_locked()
            if trial is None:
                raise KeyError("no active trial to withdraw")
            if (
                candidate_version is not None
                and trial.candidate_version != candidate_version
            ):
                raise KeyError(
                    "active trial is for candidate "
                    f"{trial.candidate_version!r}, not {candidate_version!r}"
                )
            self._invalidate_trial_locked(trial, TRIAL_WITHDRAWN)
            trial.withdrawn_at = time.time()
            trial.updated_at = trial.withdrawn_at
            proxy = self._proxies.get(trial.proxy_id)
            current = self._current_locked()
            if proxy is not None and current is not None:
                # Non-forced: if the proxy never ACKed the candidate it still
                # runs this official version and the confirmed guard skips the
                # resend; if it ACKed the candidate the version differs and the
                # restore delivery is enqueued with a fresh order token.
                self._offer_locked(proxy, current)
            return self._trial_view_locked(trial)

    # --------------------------------------------------------------- connections

    def open_connection(self, proxy_id: str, node: dict | None = None) -> int:
        """Register a stream for ``proxy_id`` and send it the right current.

        Any previous stream is retired: its mailbox is closed and its pending
        receipts are dropped, so nothing it sends later is trusted.

        If an active trial targets this proxy, the candidate is resent on the new
        stream (trial resume after reconnect); otherwise the official current
        version is sent, as before.
        """

        with self._lock:
            proxy = self._get_or_create_proxy_locked(proxy_id, node or {})
            old_conn = proxy.connection_id
            if old_conn is not None:
                self._retire_connection_locked(proxy, old_conn)
            conn_id = next(self._conn_seq)
            proxy.connection_id = conn_id
            proxy.connected_at = time.time()
            proxy.disconnected_at = None
            self._mailboxes[conn_id] = Mailbox(self._max_pending)
            trial = self._active_trial_locked()
            if trial is not None and trial.proxy_id == proxy_id:
                # A new connection must re-confirm the candidate on THIS
                # connection; reset the per-connection delivery verdict.
                trial.delivery = DELIVERY_PENDING
                trial.confirmed_connection_id = None
                trial.updated_at = time.time()
                self._offer_trial_locked(proxy, trial)
            else:
                self._offer_locked(proxy, self._current_locked(), force=True)
            return conn_id

    def close_connection(self, proxy_id: str, connection_id: int) -> None:
        with self._lock:
            proxy = self._proxies.get(proxy_id)
            if proxy is None or proxy.connection_id != connection_id:
                return
            self._retire_connection_locked(proxy, connection_id)

    def mailbox(self, connection_id: int) -> Mailbox | None:
        with self._lock:
            return self._mailboxes.get(connection_id)

    # ------------------------------------------------------------------- receipts

    def handle_ack(
        self,
        proxy_id: str,
        connection_id: int,
        version: str | None,
        nonce: str | None,
    ) -> bool:
        """Record an ACK. Returns ``True`` if it changed the proxy's state.

        The version is taken from the nonce we sent, not from the request, so
        a forged or stale ``version_info`` cannot poison the record.
        """

        with self._lock:
            proxy = self._proxies.get(proxy_id)
            if proxy is None:
                return False
            pending = self._match_receipt_locked(proxy, connection_id, nonce)
            if pending is None:
                self._note_ignored_locked(proxy, nonce)
                return False
            # Receipts are matched by nonce, so out-of-order delivery inside
            # one stream is possible.  Never let an older enqueue token
            # overwrite a newer confirmation.  Tokens are assigned per delivery
            # in enqueue order, so an explicit rollback (trial withdrawal) is
            # itself the newest delivery and is accepted.
            if pending.order_seq < proxy.confirmed_order_seq:
                proxy.ignored_receipts += 1
                proxy.pending.pop(pending.nonce, None)
                return False
            proxy.confirmed_version = pending.version
            proxy.confirmed_order_seq = pending.order_seq
            proxy.confirmed_at = time.time()
            proxy.ack_count += 1
            proxy.pending.pop(pending.nonce, None)
            self._note_trial_receipt_locked(
                pending, confirmed=True, connection_id=connection_id, reason=None
            )
            return True

    def handle_nack(
        self,
        proxy_id: str,
        connection_id: int,
        version: str | None,
        nonce: str | None,
        reason: str | None,
    ) -> bool:
        """Record a NACK without touching ``confirmed_version``."""

        with self._lock:
            proxy = self._proxies.get(proxy_id)
            if proxy is None:
                return False
            pending = self._match_receipt_locked(proxy, connection_id, nonce)
            if pending is None:
                self._note_ignored_locked(proxy, nonce)
                return False
            proxy.last_rejected_version = pending.version
            proxy.last_rejected_reason = reason or "no detail supplied by proxy"
            proxy.last_rejected_at = time.time()
            proxy.nack_count += 1
            proxy.pending.pop(pending.nonce, None)
            self._note_trial_receipt_locked(
                pending,
                confirmed=False,
                connection_id=connection_id,
                reason=proxy.last_rejected_reason,
            )
            return True

    def record_receipt(
        self,
        proxy_id: str,
        connection_id: int,
        *,
        version: str | None,
        nonce: str | None,
        error: str | None,
    ) -> bool:
        if error:
            return self.handle_nack(proxy_id, connection_id, version, nonce, error)
        return self.handle_ack(proxy_id, connection_id, version, nonce)

    # --------------------------------------------------------------- observability

    def proxy_snapshot(self, proxy_id: str) -> dict | None:
        with self._lock:
            proxy = self._proxies.get(proxy_id)
            if proxy is None:
                return None
            snap = proxy.snapshot()
            snap["trial"] = self._latest_trial_view_for_proxy_locked(proxy_id)
            return snap

    def list_proxies(self) -> list[dict]:
        with self._lock:
            rows = []
            for proxy in self._proxies.values():
                snap = proxy.snapshot()
                snap["trial"] = self._latest_trial_view_for_proxy_locked(
                    proxy.proxy_id
                )
                rows.append(snap)
            return rows

    # ------------------------------------------------------------------ internals

    def _get_or_create_proxy_locked(self, proxy_id: str, node: dict) -> ProxyState:
        proxy = self._proxies.get(proxy_id)
        if proxy is None:
            proxy = ProxyState(proxy_id=proxy_id)
            self._proxies[proxy_id] = proxy
        if node:
            proxy.node = node
        return proxy

    def _current_locked(self) -> VersionRecord | None:
        if self._current_version is None:
            return None
        return self._versions[self._current_version]

    def _active_trial_locked(self) -> TrialRecord | None:
        if self._active_trial_id is None:
            return None
        return self._trials.get(self._active_trial_id)

    def _latest_trial_for_candidate_locked(
        self, candidate_version: str
    ) -> TrialRecord | None:
        for trial in reversed(self._trials.values()):
            if trial.candidate_version == candidate_version:
                return trial
        return None

    def _trial_view_locked(self, trial: TrialRecord) -> dict:
        proxy = self._proxies.get(trial.proxy_id)
        current_conn = proxy.connection_id if proxy is not None else None
        confirmed_now = (
            trial.status == TRIAL_ACTIVE
            and trial.delivery == DELIVERY_CONFIRMED
            and trial.confirmed_connection_id is not None
            and trial.confirmed_connection_id == current_conn
        )
        return {
            "trial_id": trial.trial_id,
            "proxy_id": trial.proxy_id,
            "candidate_version": trial.candidate_version,
            "status": trial.status,
            "delivery": trial.delivery,
            "confirmed_connection_id": trial.confirmed_connection_id,
            # The exact promotion gate, exposed so callers can poll it.
            "promotable": confirmed_now,
            "confirmed_on_current_connection": confirmed_now,
            "proxy_connected": current_conn is not None,
            "table": trial.table,
            "created_at": trial.created_at,
            "updated_at": trial.updated_at,
            "confirmed_at": trial.confirmed_at,
            "last_rejected_reason": trial.last_rejected_reason,
            "rejected_at": trial.rejected_at,
            "promoted_at": trial.promoted_at,
            "withdrawn_at": trial.withdrawn_at,
            "superseded_at": trial.superseded_at,
            "superseded_by": trial.superseded_by,
        }

    def _active_trial_view_for_proxy_locked(self, proxy_id: str) -> dict | None:
        trial = self._active_trial_locked()
        if trial is None or trial.proxy_id != proxy_id:
            return None
        return self._trial_view_locked(trial)

    def _latest_trial_view_for_proxy_locked(self, proxy_id: str) -> dict | None:
        """Most recent trial (any status) targeting ``proxy_id``."""

        for trial in reversed(self._trials.values()):
            if trial.proxy_id == proxy_id:
                return self._trial_view_locked(trial)
        return None

    def _invalidate_trial_locked(
        self,
        trial: TrialRecord,
        status: str,
        *,
        superseded_by: str | None = None,
    ) -> None:
        """Mark the active trial terminal and drop its outstanding receipts.

        Dropping the pending receipts (and any still-queued deliveries) means
        ACK/NACKs for the candidate arriving afterwards cannot be matched and
        therefore cannot revive the invalidated candidate.
        """

        trial.status = status
        trial.updated_at = time.time()
        if status == TRIAL_WITHDRAWN:
            trial.withdrawn_at = trial.updated_at
        elif status == TRIAL_SUPERSEDED:
            trial.superseded_at = trial.updated_at
            trial.superseded_by = superseded_by
        self._active_trial_id = None
        proxy = self._proxies.get(trial.proxy_id)
        if proxy is None:
            return
        mailboxes = self._mailboxes
        mailbox = (
            mailboxes.get(proxy.connection_id)
            if proxy.connection_id is not None
            else None
        )
        trial_nonces = [
            nonce
            for nonce, pending in proxy.pending.items()
            if pending.kind == KIND_TRIAL and pending.trial_id == trial.trial_id
        ]
        for nonce in trial_nonces:
            self._forget_pending_locked(proxy, nonce)
            if mailbox is not None:
                mailbox.remove(nonce)

    def _note_trial_receipt_locked(
        self,
        pending: PendingReceipt,
        *,
        confirmed: bool,
        connection_id: int,
        reason: str | None,
    ) -> None:
        if pending.kind != KIND_TRIAL or not pending.trial_id:
            return
        trial = self._trials.get(pending.trial_id)
        if trial is None or trial.status != TRIAL_ACTIVE:
            return
        if self._active_trial_id != trial.trial_id:
            return
        trial.updated_at = time.time()
        if confirmed:
            trial.delivery = DELIVERY_CONFIRMED
            trial.confirmed_connection_id = connection_id
            trial.confirmed_at = trial.updated_at
        else:
            trial.delivery = DELIVERY_REJECTED
            trial.confirmed_connection_id = None
            trial.last_rejected_reason = reason or "no detail supplied by proxy"
            trial.rejected_at = trial.updated_at

    def _retire_connection_locked(self, proxy: ProxyState, conn_id: int) -> None:
        mailbox = self._mailboxes.pop(conn_id, None)
        if mailbox is not None:
            mailbox.close()
        if proxy.connection_id == conn_id:
            proxy.connection_id = None
            proxy.disconnected_at = time.time()
        # Receipts that belonged to that stream can never be valid again.
        proxy.pending.clear()

    def _offer_locked(
        self,
        proxy: ProxyState,
        record: VersionRecord | None,
        force: bool = False,
    ) -> None:
        if record is None:
            return
        self._dispatch_locked(
            proxy,
            version=record.version,
            table=record.table,
            force=force,
            kind=KIND_OFFICIAL,
            trial_id=None,
        )

    def _offer_trial_locked(
        self, proxy: ProxyState, trial: TrialRecord, force: bool = True
    ) -> None:
        self._dispatch_locked(
            proxy,
            version=trial.candidate_version,
            table=trial.table,
            force=force,
            kind=KIND_TRIAL,
            trial_id=trial.trial_id,
        )

    def _dispatch_locked(
        self,
        proxy: ProxyState,
        *,
        version: str,
        table: dict,
        force: bool,
        kind: str,
        trial_id: str | None,
    ) -> None:
        conn_id = proxy.connection_id
        if conn_id is None:
            return
        mailbox = self._mailboxes.get(conn_id)
        if mailbox is None:
            return
        if not force and proxy.confirmed_version == version:
            return
        order_seq = next(self._order_seq)
        nonce = f"{conn_id}-{next(self._nonce_seq)}"
        proxy.pending[nonce] = PendingReceipt(
            version=version,
            nonce=nonce,
            connection_id=conn_id,
            sent_at=time.time(),
            order_seq=order_seq,
            kind=kind,
            trial_id=trial_id,
        )
        proxy.sent_count += 1
        evicted = mailbox.put(
            Delivery(
                version=version,
                nonce=nonce,
                config=routes.build_route_config(table),
            )
        )
        # The mailbox is capped; if it dropped an undelivered response, that
        # version can no longer be receipted.
        if evicted is not None:
            self._forget_pending_locked(proxy, evicted.nonce)
        # A proxy may sit on responses without ACKing them (e.g. a synthetic
        # client that never reads).  Cap the un-receipted set so memory stays
        # bounded; the newest versions are the ones that survive.
        while len(proxy.pending) > self._max_pending:
            oldest_nonce = next(iter(proxy.pending))
            self._forget_pending_locked(proxy, oldest_nonce)
            mailbox.remove(oldest_nonce)

    def _match_receipt_locked(
        self, proxy: ProxyState, connection_id: int, nonce: str | None
    ) -> PendingReceipt | None:
        if not nonce:
            return None
        if proxy.connection_id != connection_id:
            return None
        pending = proxy.pending.get(nonce)
        if pending is None or pending.connection_id != connection_id:
            return None
        return pending

    @staticmethod
    def _note_ignored_locked(proxy: ProxyState, nonce: str | None) -> None:
        # An empty nonce is Envoy's normal first request on a new stream, not a
        # stale receipt; don't count it as something we ignored.
        if nonce:
            proxy.ignored_receipts += 1

    @staticmethod
    def _forget_pending_locked(proxy: ProxyState, nonce: str) -> None:
        if proxy.pending.pop(nonce, None) is not None:
            proxy.superseded_count += 1
