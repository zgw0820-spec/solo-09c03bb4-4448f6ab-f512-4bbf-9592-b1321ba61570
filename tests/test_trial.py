"""Trial (canary) flow tests.

Covers the one-proxy trial API and state machine:

* candidate is delivered only to the designated proxy and never enters the
  official release history until promoted;
* promotion is gated on an ACK on the proxy's *current* connection; pending
  and rejected candidates are refused;
* reconnect while the candidate is unconfirmed resends the candidate and only
  then can it be promoted;
* withdraw and preemption by a new official release invalidate the trial,
  drop outstanding candidate receipts and restore the official table;
* an invalidated candidate can never be promoted, in any interleaving.

The reconnect and preemption scenarios also run over the real v3 RDS gRPC
stream with :class:`tests.xds_client.XdsClient`.
"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from app.routes import bad_route_table, default_route_table
from app.state import (
    DELIVERY_PENDING,
    TRIAL_ACTIVE,
    TRIAL_PROMOTED,
    TRIAL_SUPERSEDED,
    TRIAL_WITHDRAWN,
    RouteState,
)
from tests.conftest import wait_until
from tests.xds_client import XdsClient


def drain(mailbox, timeout: float = 0.05):
    out = []
    while True:
        item = mailbox.get(timeout)
        if item is None:
            return out
        out.append(item)


def make_http(state: RouteState) -> TestClient:
    return TestClient(create_app(state))


def ack_seed(state: RouteState, proxy_id: str, conn: int) -> None:
    first = drain(state.mailbox(conn))[0]
    assert first.version == "v0"
    assert state.handle_ack(proxy_id, conn, first.version, first.nonce)


# ----------------------------------------------------------- state-machine level


def test_trial_candidate_is_sent_only_to_target_and_kept_out_of_history():
    state = RouteState(max_pending_per_proxy=2)
    state.publish(default_route_table(), "v0")
    canary_conn = state.open_connection("canary", {"id": "canary"})
    other_conn = state.open_connection("other", {"id": "other"})
    ack_seed(state, "canary", canary_conn)
    ack_seed(state, "other", other_conn)

    view = state.create_trial(
        "canary", "cand-1", default_route_table(version_label="cand-1")
    )
    assert view["status"] == TRIAL_ACTIVE
    assert view["delivery"] == DELIVERY_PENDING
    assert view["promotable"] is False
    assert view["confirmed_on_current_connection"] is False

    canary_items = drain(state.mailbox(canary_conn))
    assert [d.version for d in canary_items] == ["cand-1"]
    snap = state.proxy_snapshot("canary")
    assert snap["pending_versions"] == ["cand-1"]
    # The other proxy's mailbox stays empty: the candidate is not fanned out.
    assert drain(state.mailbox(other_conn), timeout=0.1) == []

    # Official surface is unchanged: only v0 exists and is current.
    assert state.current_version() == "v0"
    assert [v["version"] for v in state.all_versions()] == ["v0"]
    assert snap["confirmed_version"] == "v0"
    assert snap["trial"]["candidate_version"] == "cand-1"


def test_promote_refuses_pending_and_rejected_candidate():
    state = RouteState(max_pending_per_proxy=2)
    state.publish(default_route_table(), "v0")
    conn = state.open_connection("canary", {"id": "canary"})
    ack_seed(state, "canary", conn)

    state.create_trial("canary", "cand-p", default_route_table("cand-p"))
    cand = drain(state.mailbox(conn))[0]

    # Still awaiting confirmation.
    with pytest.raises(ValueError, match="not been confirmed"):
        state.promote_trial("cand-p")

    # The proxy rejects the candidate (e.g. unknown cluster with validate_clusters).
    assert state.handle_nack(
        "canary", conn, cand.version, cand.nonce, "route: unknown cluster 'nope'"
    )
    view = state.active_trial_view()
    assert view["delivery"] == "rejected"
    assert view["promotable"] is False
    assert state.proxy_snapshot("canary")["confirmed_version"] == "v0"
    assert state.proxy_snapshot("canary")["last_rejected_version"] == "cand-p"

    with pytest.raises(ValueError, match="was rejected"):
        state.promote_trial("cand-p")


def test_promotion_gate_uses_current_connection_and_reconnect_resends_candidate():
    state = RouteState(max_pending_per_proxy=2)
    state.publish(default_route_table(), "v0")
    conn1 = state.open_connection("canary", {"id": "canary"})
    ack_seed(state, "canary", conn1)
    other_conn = state.open_connection("other", {"id": "other"})
    ack_seed(state, "other", other_conn)

    state.create_trial("canary", "cand-rc", default_route_table("cand-rc"))
    first = drain(state.mailbox(conn1))[0]
    assert state.handle_ack("canary", conn1, first.version, first.nonce)
    assert state.active_trial_view()["promotable"] is True

    # Reconnect before promotion: the old stream is retired and the candidate
    # is resent on the new connection.  The old ACK no longer satisfies the
    # current-connection gate.
    conn2 = state.open_connection("canary", {"id": "canary"})
    assert conn2 != conn1
    resent = drain(state.mailbox(conn2))
    assert [d.version for d in resent] == ["cand-rc"]
    view = state.active_trial_view()
    assert view["delivery"] == DELIVERY_PENDING
    assert view["confirmed_on_current_connection"] is False
    with pytest.raises(ValueError, match="current connection"):
        state.promote_trial("cand-rc")

    # ACK on the current connection unlocks promotion.
    assert state.handle_ack("canary", conn2, resent[0].version, resent[0].nonce)
    assert state.active_trial_view()["promotable"] is True

    promoted = state.promote_trial("cand-rc")
    assert promoted["status"] == TRIAL_PROMOTED
    assert state.current_version() == "cand-rc"
    assert [v["version"] for v in state.all_versions()] == ["v0", "cand-rc"]

    # The target is not re-sent (already confirmed); every other proxy gets
    # the same promoted config.
    assert drain(state.mailbox(conn2), timeout=0.05) == []
    others = drain(state.mailbox(other_conn))
    assert [d.version for d in others] == ["cand-rc"]


def test_withdraw_confirmed_trial_restores_official_table_and_blocks_promotion():
    state = RouteState(max_pending_per_proxy=2)
    state.publish(default_route_table(), "v0")
    conn = state.open_connection("canary", {"id": "canary"})
    ack_seed(state, "canary", conn)

    state.create_trial("canary", "cand-w", default_route_table("cand-w"))
    cand = drain(state.mailbox(conn))[0]
    assert state.handle_ack("canary", conn, cand.version, cand.nonce)
    assert state.proxy_snapshot("canary")["confirmed_version"] == "cand-w"

    view = state.withdraw_trial("cand-w")
    assert view["status"] == TRIAL_WITHDRAWN
    assert state.active_trial_view() is None

    # The target is offered the official table again; the fresh order token
    # lets the rollback ACK move confirmed back to v0 despite cand being newer.
    restore = drain(state.mailbox(conn))[0]
    assert restore.version == "v0"
    assert state.handle_ack("canary", conn, restore.version, restore.nonce)
    assert state.proxy_snapshot("canary")["confirmed_version"] == "v0"

    # The candidate's receipt can no longer be matched; it cannot revive the trial.
    assert not state.handle_ack("canary", conn, "cand-w", cand.nonce)
    assert state.proxy_snapshot("canary")["ignored_receipts"] == 1

    with pytest.raises(ValueError, match="withdrawn"):
        state.promote_trial("cand-w")
    history = {t["candidate_version"]: t["status"] for t in state.list_trials()}
    assert history == {"cand-w": TRIAL_WITHDRAWN}


def test_withdraw_pending_trial_drops_candidate_and_proxy_keeps_official():
    state = RouteState(max_pending_per_proxy=2)
    state.publish(default_route_table(), "v0")
    conn = state.open_connection("canary", {"id": "canary"})
    ack_seed(state, "canary", conn)

    state.create_trial("canary", "cand-pending", default_route_table("cand-pending"))
    cand = next(iter(state.proxy_snapshot("canary")["pending_versions"]))
    assert cand == "cand-pending"
    # Leave the candidate delivery queued and unreceipted, then withdraw.
    view = state.withdraw_trial()
    assert view["status"] == TRIAL_WITHDRAWN

    snap = state.proxy_snapshot("canary")
    assert snap["pending_versions"] == []
    assert snap["confirmed_version"] == "v0"
    # The queued candidate delivery was removed from the mailbox; no restore
    # resend is needed because the proxy already runs v0.
    assert drain(state.mailbox(conn), timeout=0.1) == []
    with pytest.raises(ValueError, match="withdrawn"):
        state.promote_trial("cand-pending")


def test_official_publish_preempts_confirmed_trial_and_fans_official():
    state = RouteState(max_pending_per_proxy=2)
    state.publish(default_route_table(), "v0")
    canary = state.open_connection("canary", {"id": "canary"})
    other = state.open_connection("other", {"id": "other"})
    ack_seed(state, "canary", canary)
    ack_seed(state, "other", other)

    state.create_trial("canary", "cand-s", default_route_table("cand-s"))
    cand = drain(state.mailbox(canary))[0]
    state.handle_ack("canary", canary, cand.version, cand.nonce)

    # A new official release races ahead and preempts the trial.
    state.publish(default_route_table("v1"), "v1")
    trial = state.list_trials()[0]
    assert trial["status"] == TRIAL_SUPERSEDED
    assert trial["superseded_by"] == "v1"
    assert state.active_trial_view() is None

    canary_next = drain(state.mailbox(canary))
    other_next = drain(state.mailbox(other))
    assert [d.version for d in canary_next] == ["v1"]
    assert [d.version for d in other_next] == ["v1"]
    state.handle_ack("canary", canary, canary_next[0].version, canary_next[0].nonce)
    state.handle_ack("other", other, other_next[0].version, other_next[0].nonce)
    assert state.proxy_snapshot("canary")["confirmed_version"] == "v1"
    assert state.proxy_snapshot("other")["confirmed_version"] == "v1"

    with pytest.raises(ValueError, match="superseded"):
        state.promote_trial("cand-s")


def test_preemption_drops_outstanding_candidate_receipts():
    state = RouteState(max_pending_per_proxy=2)
    state.publish(default_route_table(), "v0")
    conn = state.open_connection("canary", {"id": "canary"})
    ack_seed(state, "canary", conn)

    state.create_trial("canary", "cand-q", default_route_table("cand-q"))
    pending_nonce = next(iter(state._proxies["canary"].pending))

    state.publish(default_route_table("v1"), "v1")
    # The trial's pending receipt was removed before the official fan-out.
    assert "cand-q" not in state.proxy_snapshot("canary")["pending_versions"]
    items = drain(state.mailbox(conn))
    assert [d.version for d in items] == ["v1"]
    # A late candidate ACK on the live connection is now unmatched.
    assert not state.handle_ack("canary", conn, "cand-q", pending_nonce)
    assert state.proxy_snapshot("canary")["ignored_receipts"] == 1


def test_invalidated_candidate_does_not_recover_but_a_new_trial_can_start():
    state = RouteState(max_pending_per_proxy=2)
    state.publish(default_route_table(), "v0")
    conn = state.open_connection("canary", {"id": "canary"})
    ack_seed(state, "canary", conn)

    # First trial: confirmed, then withdrawn.
    state.create_trial("canary", "cand-reuse", default_route_table("cand-reuse"))
    first = drain(state.mailbox(conn))[0]
    state.handle_ack("canary", conn, first.version, first.nonce)
    state.withdraw_trial("cand-reuse")
    assert state.list_trials()[0]["status"] == TRIAL_WITHDRAWN
    with pytest.raises(ValueError, match="withdrawn"):
        state.promote_trial("cand-reuse")

    # The withdrawal restores the official v0; consume and ACK that delivery so
    # the proxy is back on the official table before the next trial.
    restore = drain(state.mailbox(conn))[0]
    assert restore.version == "v0"
    state.handle_ack("canary", conn, restore.version, restore.nonce)

    # The same version label may be used by a brand-new trial; the old record
    # stays terminal and the new one is independently confirmable/promotable.
    state.create_trial("canary", "cand-reuse", default_route_table("cand-reuse-2"))
    second = drain(state.mailbox(conn))[0]
    assert second.version == "cand-reuse"
    with pytest.raises(ValueError, match="not been confirmed"):
        state.promote_trial("cand-reuse")
    state.handle_ack("canary", conn, second.version, second.nonce)
    promoted = state.promote_trial("cand-reuse")
    assert promoted["status"] == TRIAL_PROMOTED
    assert state.current_version() == "cand-reuse"
    statuses = [t["status"] for t in state.list_trials()]
    assert statuses == [TRIAL_WITHDRAWN, TRIAL_PROMOTED]


def test_promote_then_withdraw_interleaving():
    state = RouteState(max_pending_per_proxy=2)
    state.publish(default_route_table(), "v0")
    conn = state.open_connection("canary", {"id": "canary"})
    ack_seed(state, "canary", conn)
    state.create_trial("canary", "cand-pw", default_route_table("cand-pw"))
    cand = drain(state.mailbox(conn))[0]
    state.handle_ack("canary", conn, cand.version, cand.nonce)

    # Promotion wins the interleaving: the candidate is official.  A subsequent
    # withdraw has no active trial and must not roll the official table back.
    assert state.promote_trial("cand-pw")["status"] == TRIAL_PROMOTED
    with pytest.raises(KeyError):
        state.withdraw_trial()
    assert state.current_version() == "cand-pw"


# ----------------------------------------------------------------- HTTP surface


def test_trial_http_happy_path_and_validation():
    state = RouteState(max_pending_per_proxy=2)
    state.publish(default_route_table(), "v0")
    client = make_http(state)

    # Unknown target proxy is accepted: it may connect later and receive the
    # candidate on its first stream.
    resp = client.post(
        "/trials",
        json={
            "proxy_id": "future-proxy",
            "candidate_version": "cand-x",
            "table": default_route_table("cand-x"),
        },
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["trial_id"].startswith("trial-")
    assert body["proxy_id"] == "future-proxy"
    assert body["promotable"] is False
    assert body["proxy_connected"] is False
    # The version label is stamped into the visible response header.
    assert (
        body["table"]["virtual_hosts"][0]["response_headers_to_add"][0]["header"][
            "value"
        ]
        == "cand-x"
    )

    active = client.get("/trials/active").json()["trial"]
    assert active["candidate_version"] == "cand-x"

    # Only one active trial at a time.
    conflict = client.post(
        "/trials",
        json={
            "proxy_id": "future-proxy",
            "candidate_version": "cand-y",
            "table": default_route_table("cand-y"),
        },
    )
    assert conflict.status_code == 409

    # Malformed and wrong-name tables are rejected before any state change.
    bad = default_route_table("cand-z")
    bad["virtual_hosts"][0]["no_such_field"] = True
    assert (
        client.post(
            "/trials",
            json={"proxy_id": "p", "candidate_version": "cand-z", "table": bad},
        ).status_code
        == 422
    )
    wrong_name = default_route_table("cand-z")
    wrong_name["name"] = "not_local_route"
    assert (
        client.post(
            "/trials",
            json={"proxy_id": "p", "candidate_version": "cand-z", "table": wrong_name},
        ).status_code
        == 422
    )

    # Promoting an unknown version is 404; the active unconfirmed/offline one is 409.
    assert client.post("/trials/promote", json={"candidate_version": "nope"}).status_code == 404
    promote = client.post("/trials/promote", json={"candidate_version": "cand-x"})
    assert promote.status_code == 409
    assert "current connection" in promote.json()["detail"]

    # Withdraw by a mismatched version is 404; plain withdraw succeeds and
    # restores the official current (v0).
    assert (
        client.post("/trials/withdraw", json={"candidate_version": "other"}).status_code
        == 404
    )
    withdrawn = client.post("/trials/withdraw", json={})
    assert withdrawn.status_code == 200
    assert withdrawn.json()["trial"]["status"] == TRIAL_WITHDRAWN
    assert withdrawn.json()["restored_version"] == "v0"
    assert client.get("/trials/active").json()["trial"] is None
    # The withdrawn candidate cannot be promoted.
    again = client.post("/trials/promote", json={"candidate_version": "cand-x"})
    assert again.status_code == 409
    assert "withdrawn" in again.json()["detail"]


def test_trial_http_promotion_then_official_endpoints_reflect_new_current():
    state = RouteState(max_pending_per_proxy=2)
    state.publish(default_route_table(), "v0")
    client = make_http(state)

    conn = state.open_connection("edge-1", {"id": "edge-1"})
    ack_seed(state, "edge-1", conn)

    created = client.post(
        "/trials",
        json={
            "proxy_id": "edge-1",
            "candidate_version": "cand-http",
            "table": default_route_table("cand-http"),
        },
    )
    assert created.status_code == 200
    cand = drain(state.mailbox(conn))[0]
    state.handle_ack("edge-1", conn, cand.version, cand.nonce)

    promoted = client.post(
        "/trials/promote", json={"candidate_version": "cand-http"}
    )
    assert promoted.status_code == 200, promoted.text
    assert promoted.json()["version"] == "cand-http"

    current = client.get("/route-table").json()
    assert current["version"] == "cand-http"
    versions = client.get("/versions").json()
    assert versions["current_version"] == "cand-http"
    assert [v["version"] for v in versions["versions"]] == ["v0", "cand-http"]

    view = client.get("/proxies/edge-1/versions").json()
    assert view["confirmed_version"] == "cand-http"
    # Trial state is exposed on the full per-proxy snapshot and /trials.
    full = client.get("/proxies/edge-1").json()
    assert full["trial"]["status"] == TRIAL_PROMOTED
    assert full["trial"]["promotable"] is False
    assert client.get("/trials/active").json()["trial"] is None

    # Re-promoting an already promoted candidate is a conflict, not a recovery.
    repeat = client.post(
        "/trials/promote", json={"candidate_version": "cand-http"}
    )
    assert repeat.status_code == 409
    assert "already promoted" in repeat.json()["detail"]


# ------------------------------------------------- real gRPC stream scenarios


def _wait_versions(client: XdsClient, version: str, count: int = 1, timeout: float = 5.0):
    return wait_until(
        lambda: client.versions_seen().count(version) >= count,
        timeout=timeout,
    )


def test_grpc_reconnect_with_pending_candidate_resumes_and_promotes(stack):
    """Required self-test 1: reconnect while the candidate is unconfirmed."""

    http = TestClient(stack.app)

    def policy(item):
        # ACK the seed and everything later except the candidate, which stays
        # unconfirmed on the first connection.
        return "silent" if item.version == "cand-reconn" else "ack"

    trial_proxy = XdsClient(stack.target, "edge-trial", on_response=policy)
    other_proxy = XdsClient(stack.target, "edge-other")
    trial_proxy.start()
    other_proxy.start()
    assert trial_proxy.wait_for_version("v0")
    assert other_proxy.wait_for_version("v0")

    resp = http.post(
        "/trials",
        json={
            "proxy_id": "edge-trial",
            "candidate_version": "cand-reconn",
            "table": default_route_table("cand-reconn"),
        },
    )
    assert resp.status_code == 200, resp.text
    assert trial_proxy.wait_for_version("cand-reconn") is not None
    wait_until(
        lambda: stack.state.active_trial_view()["delivery"] == DELIVERY_PENDING
    )

    # Promotion is refused while the candidate is only pending.
    blocked = http.post("/trials/promote", json={"candidate_version": "cand-reconn"})
    assert blocked.status_code == 409

    # The trial proxy disconnects before confirming; pending receipts die with
    # the stream.  Reconnect with a normal ACK policy.
    trial_proxy.stop()
    wait_until(
        lambda: stack.state.proxy_snapshot("edge-trial")["connected"] is False
    )

    reconnected = XdsClient(stack.target, "edge-trial")
    reconnected.start()
    # The very first config on the new stream is the resumed candidate.
    assert reconnected.history[0].version == "cand-reconn", reconnected.versions_seen()
    assert reconnected.wait_for_version("cand-reconn") is not None

    view = wait_until(
        lambda: (
            lambda v: v if v and v["confirmed_on_current_connection"] else None
        )(stack.state.active_trial_view())
    )
    assert view["promotable"] is True
    assert view["confirmed_connection_id"] == stack.state.proxy_snapshot(
        "edge-trial"
    )["connection_id"]

    promoted = http.post(
        "/trials/promote", json={"candidate_version": "cand-reconn"}
    )
    assert promoted.status_code == 200, promoted.text
    assert http.get("/route-table").json()["version"] == "cand-reconn"

    # The other entry receives the same promoted configuration.
    assert other_proxy.wait_for_version("cand-reconn") is not None
    wait_until(
        lambda: (
            lambda s: s if s and s["confirmed_version"] == "cand-reconn" else None
        )(stack.state.proxy_snapshot("edge-other"))
    )
    wait_until(
        lambda: (
            lambda s: s if s and s["confirmed_version"] == "cand-reconn" else None
        )(stack.state.proxy_snapshot("edge-trial"))
    )
    other_cfg = next(
        r.config
        for r in other_proxy.history
        if r.version == "cand-reconn"
    )
    header = other_cfg.virtual_hosts[0].response_headers_to_add[0].header
    assert header.key == "x-route-version" and header.value == "cand-reconn"

    reconnected.stop()
    other_proxy.stop()


def test_grpc_official_release_preempts_trial_and_restores_official(stack):
    """Required self-test 2: a new official release supersedes the trial."""

    http = TestClient(stack.app)
    canary = XdsClient(stack.target, "edge-canary")
    backup = XdsClient(stack.target, "edge-backup")
    canary.start()
    backup.start()
    assert canary.wait_for_version("v0")
    assert backup.wait_for_version("v0")

    resp = http.post(
        "/trials",
        json={
            "proxy_id": "edge-canary",
            "candidate_version": "cand-preempt",
            "table": default_route_table("cand-preempt"),
        },
    )
    assert resp.status_code == 200, resp.text
    assert canary.wait_for_version("cand-preempt") is not None
    wait_until(
        lambda: stack.state.active_trial_view()["promotable"] is True
    )
    assert (
        canary.history[-1].config.virtual_hosts[0].response_headers_to_add[0].header.value
        == "cand-preempt"
    )

    # A new official release goes out (and preempts the active trial).
    pub = http.post(
        "/route-table",
        json={"version": "official-v1", "table": default_route_table("official-v1")},
    )
    assert pub.status_code == 200, pub.text

    assert http.get("/trials/active").json()["trial"] is None
    trials = http.get("/trials").json()["trials"]
    mine = [t for t in trials if t["candidate_version"] == "cand-preempt"][0]
    assert mine["status"] == TRIAL_SUPERSEDED
    assert mine["superseded_by"] == "official-v1"

    # Both proxies converge on the new official table; the canary never stays
    # on the invalidated candidate.
    _wait_versions(canary, "official-v1")
    _wait_versions(backup, "official-v1")
    wait_until(
        lambda: (
            lambda s: s if s and s["confirmed_version"] == "official-v1" else None
        )(stack.state.proxy_snapshot("edge-canary"))
    )
    wait_until(
        lambda: (
            lambda s: s if s and s["confirmed_version"] == "official-v1" else None
        )(stack.state.proxy_snapshot("edge-backup"))
    )
    restored = next(
        r for r in canary.history if r.version == "official-v1"
    )
    assert (
        restored.config.virtual_hosts[0].response_headers_to_add[0].header.value
        == "official-v1"
    )

    # The invalidated candidate cannot be promoted.
    promote = http.post(
        "/trials/promote", json={"candidate_version": "cand-preempt"}
    )
    assert promote.status_code == 409
    assert "superseded" in promote.json()["detail"]

    canary.stop()
    backup.stop()


def test_grpc_withdraw_restores_official_after_candidate_was_confirmed(stack):
    http = TestClient(stack.app)
    canary = XdsClient(stack.target, "edge-withdraw")
    canary.start()
    assert canary.wait_for_version("v0")

    http.post(
        "/trials",
        json={
            "proxy_id": "edge-withdraw",
            "candidate_version": "cand-drop",
            "table": default_route_table("cand-drop"),
        },
    )
    assert canary.wait_for_version("cand-drop") is not None
    wait_until(
        lambda: stack.state.active_trial_view()["promotable"] is True
    )
    assert stack.state.proxy_snapshot("edge-withdraw")["confirmed_version"] == "cand-drop"

    withdrawn = http.post("/trials/withdraw", json={"candidate_version": "cand-drop"})
    assert withdrawn.status_code == 200, withdrawn.text
    assert withdrawn.json()["restored_version"] == "v0"

    # A fresh v0 delivery (new nonce/order token) reaches the proxy and is ACKed.
    _wait_versions(canary, "v0", count=2)
    wait_until(
        lambda: (
            lambda s: s if s and s["confirmed_version"] == "v0" else None
        )(stack.state.proxy_snapshot("edge-withdraw"))
    )
    assert http.post(
        "/trials/promote", json={"candidate_version": "cand-drop"}
    ).status_code == 409
    canary.stop()


def test_grpc_rejected_candidate_is_recorded_and_not_promotable(stack):
    """A real RDS stream carrying a table the proxy policy rejects (NACK)."""

    http = TestClient(stack.app)

    def policy(item):
        return "nack" if item.version == "cand-bad" else "ack"

    proxy = XdsClient(stack.target, "edge-bad-trial", on_response=policy)
    proxy.start()
    assert proxy.wait_for_version("v0")

    bad_table = bad_route_table(version_label="cand-bad")
    resp = http.post(
        "/trials",
        json={
            "proxy_id": "edge-bad-trial",
            "candidate_version": "cand-bad",
            "table": bad_table,
        },
    )
    assert resp.status_code == 200, resp.text
    assert proxy.wait_for_version("cand-bad") is not None

    view = wait_until(
        lambda: (
            lambda v: v
            if v and v["delivery"] == "rejected" and v["last_rejected_reason"]
            else None
        )(stack.state.active_trial_view())
    )
    assert "route rejected by synthetic proxy edge-bad-trial" in (
        view["last_rejected_reason"] or ""
    )
    assert view["promotable"] is False

    promote = http.post("/trials/promote", json={"candidate_version": "cand-bad"})
    assert promote.status_code == 409
    assert "was rejected" in promote.json()["detail"]

    # Withdraw cleans up and the proxy stays on its last confirmed official.
    withdrawn = http.post("/trials/withdraw", json={})
    assert withdrawn.status_code == 200
    wait_until(
        lambda: stack.state.proxy_snapshot("edge-bad-trial")["confirmed_version"]
        == "v0"
    )
    proxy.stop()
