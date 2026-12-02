"""FastAPI HTTP surface: publish route tables and answer on-call queries."""

from __future__ import annotations

import logging
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from . import routes
from .state import RouteState

log = logging.getLogger(__name__)


class PublishRequest(BaseModel):
    table: dict[str, Any] = Field(
        ..., description="A complete envoy.config.route.v3.RouteConfiguration in proto-JSON"
    )
    version: str | None = Field(
        default=None,
        description="Optional explicit version label; auto-assigned when omitted",
    )


class TrialRequest(BaseModel):
    proxy_id: str = Field(
        ...,
        min_length=1,
        description="Node id of the single Envoy/proxy that receives the candidate",
    )
    candidate_version: str = Field(
        ...,
        min_length=1,
        description="Candidate version label; this becomes the official version on promotion",
    )
    table: dict[str, Any] = Field(
        ...,
        description=(
            "A complete envoy.config.route.v3.RouteConfiguration in proto-JSON "
            "for the candidate; only this proxy receives it until promotion"
        ),
    )


class PromoteTrialRequest(BaseModel):
    candidate_version: str = Field(
        ..., min_length=1, description="Candidate version to promote"
    )


class WithdrawTrialRequest(BaseModel):
    candidate_version: str | None = Field(
        default=None,
        description="Optional candidate version; defaults to the active trial",
    )


def create_app(state: RouteState) -> FastAPI:
    app = FastAPI(
        title="Route release control plane",
        description=(
            "Serves one full RouteConfiguration over Envoy v3 RDS and reports, "
            "per proxy, the last confirmed version, the last rejected version "
            "and why.  Includes a one-proxy trial (canary) flow: send a "
            "candidate table to a single proxy, confirm it on its current "
            "connection, then promote it to every proxy."
        ),
        version="0.2.0",
    )
    app.state.routes = state

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/upstream")
    def upstream() -> dict[str, str]:
        """Stand-in backend so demo requests through Envoy have somewhere to go."""

        return {"upstream": "control-plane", "served_by": "/upstream"}

    @app.get("/route-table")
    def route_table() -> dict[str, Any]:
        """The official table currently being served (i.e. the newest release).

        A trial candidate is never returned here until it is promoted.
        """

        record = state.current_record()
        if record is None:
            raise HTTPException(status_code=404, detail="no route table published yet")
        return {"version": record.version, "table": record.table}

    @app.post("/route-table")
    def publish(payload: PublishRequest) -> dict[str, Any]:
        """Publish a complete route table as a new official version and fan it out.

        If a trial is active this also preempts and invalidates it; the trial
        target is switched to this new official table.
        """

        table = payload.table
        version = payload.version
        if version:
            table = routes.retag_table(table, version)
        try:
            routes.build_route_config(table)
        except Exception as exc:
            raise HTTPException(
                status_code=422, detail=f"invalid RouteConfiguration: {exc}"
            ) from exc
        try:
            record = state.publish(table, version=version)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        log.info("published route version %s", record.version)
        return {"version": record.version, "table": record.table}

    @app.get("/versions")
    def versions() -> dict[str, Any]:
        """Official release history.  Trial candidates appear only after promotion."""

        return {
            "current_version": state.current_version(),
            "versions": state.all_versions(),
        }

    @app.get("/proxies")
    def proxies() -> dict[str, Any]:
        """Every proxy seen so far, latest state and outstanding receipts."""

        return {
            "max_pending_versions_per_proxy": state.max_pending_per_proxy,
            "proxies": state.list_proxies(),
        }

    @app.get("/proxies/{proxy_id}")
    def proxy(proxy_id: str) -> dict[str, Any]:
        snap = state.proxy_snapshot(proxy_id)
        if snap is None:
            raise HTTPException(status_code=404, detail=f"unknown proxy {proxy_id!r}")
        return snap

    @app.get("/proxies/{proxy_id}/versions")
    def proxy_versions(proxy_id: str) -> dict[str, Any]:
        """The on-call view: confirmed version, last rejection, pending work.

        The response shape is kept stable; trial state is available from
        ``GET /proxies/{id}`` (``trial``) and ``GET /trials/active``.
        """

        snap = state.proxy_snapshot(proxy_id)
        if snap is None:
            raise HTTPException(status_code=404, detail=f"unknown proxy {proxy_id!r}")
        return {
            "proxy_id": proxy_id,
            "confirmed_version": snap["confirmed_version"],
            "last_rejected_version": snap["last_rejected_version"],
            "last_rejected_reason": snap["last_rejected_reason"],
            "pending_versions": snap["pending_versions"],
            "connected": snap["connected"],
        }

    # ------------------------------------------------------------------- trials

    @app.post("/trials")
    def create_trial(payload: TrialRequest) -> dict[str, Any]:
        """Start the one active trial: send ``candidate_version`` + full table
        to ``proxy_id`` only.

        Each trial carries exactly one candidate version.  A second trial is
        rejected while one is active; promote or withdraw the current one first.
        """

        table = routes.retag_table(payload.table, payload.candidate_version)
        try:
            routes.build_route_config(table)
        except Exception as exc:
            raise HTTPException(
                status_code=422, detail=f"invalid RouteConfiguration: {exc}"
            ) from exc
        try:
            view = state.create_trial(
                proxy_id=payload.proxy_id,
                candidate_version=payload.candidate_version,
                table=table,
            )
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        log.info(
            "trial %s started proxy=%s candidate=%s",
            view["trial_id"],
            payload.proxy_id,
            payload.candidate_version,
        )
        return view

    @app.get("/trials")
    def list_trials() -> dict[str, Any]:
        """All trials in creation order, including promoted/withdrawn/superseded."""

        return {
            "active_trial_id": state.active_trial_id,
            "trials": state.list_trials(),
        }

    @app.get("/trials/active")
    def active_trial() -> dict[str, Any]:
        """The currently active trial with its live promotion gate, or ``null``."""

        return {"trial": state.active_trial_view()}

    @app.post("/trials/promote")
    def promote_trial(payload: PromoteTrialRequest) -> dict[str, Any]:
        """Promote the active trial's candidate by version number.

        Only a candidate confirmed by its target on the current connection is
        eligible (HTTP 409 otherwise).  Promotion makes the candidate table the
        official current release and fans the same config out to every proxy.
        """

        try:
            view = state.promote_trial(payload.candidate_version)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc.args[0])) from exc
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        log.info("trial candidate %s promoted", payload.candidate_version)
        return {
            "promoted": payload.candidate_version,
            "version": payload.candidate_version,
            "table": view["table"],
            "trial": view,
        }

    @app.post("/trials/withdraw")
    def withdraw_trial(payload: WithdrawTrialRequest) -> dict[str, Any]:
        """Withdraw the active trial.

        The candidate is invalidated and the trial proxy is restored to the
        official table that is current now.  The candidate can never be promoted
        afterwards.
        """

        try:
            view = state.withdraw_trial(payload.candidate_version)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc.args[0])) from exc
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        log.info(
            "trial %s withdrawn candidate=%s",
            view["trial_id"],
            view["candidate_version"],
        )
        return {
            "withdrawn": view["trial_id"],
            "trial": view,
            "restored_version": state.current_version(),
        }

    # Singular-path aliases for the same trial operations (the plural
    # /trials* routes above are the canonical API).
    app.add_api_route("/trial", create_trial, methods=["POST"])
    app.add_api_route("/trial/active", active_trial, methods=["GET"])
    app.add_api_route("/trial/promote", promote_trial, methods=["POST"])
    app.add_api_route("/trial/withdraw", withdraw_trial, methods=["POST"])

    @app.post("/demo/publish")
    def demo_publish(
        version: str | None = None,
        broken: bool = False,
    ) -> dict[str, Any]:
        """Convenience helper used by the compose demo and the smoke script."""

        table = (
            routes.bad_route_table(version_label=version or "bad")
            if broken
            else routes.default_route_table(version_label=version or "v0")
        )
        try:
            record = state.publish(table, version=version)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return {"version": record.version, "broken": broken}

    return app
