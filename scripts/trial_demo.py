#!/usr/bin/env python3
"""End-to-end trial (canary) walkthrough against a running stack.

Drives the trial HTTP API against the Docker Compose services (control plane +
two real Envoys) and asserts every rule from the rollout workflow:

  1. a good candidate is sent only to the trial proxy, confirmed by that Envoy
     on its current connection, then promoted; the second Envoy receives the
     same version;
  2. a table Envoy rejects (unknown cluster + validate_clusters) is recorded as
     rejected and cannot be promoted; withdrawing restores the official table;
  3. a new official release preempts an active trial and the trial proxy falls
     back to the new official table; the preempted candidate cannot promote;
  4. withdrawing a confirmed trial restores the current official table and the
     withdrawn candidate cannot promote.

Only the Python standard library is used, so it runs with the system Python:

    docker compose up --build -d
    python3 scripts/trial_demo.py

Use --base-url/--ingress/--ingress2 to point at a local (non-Docker) stack.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from copy import deepcopy

BAD_CLUSTER = "cluster-that-does-not-exist"


# --------------------------------------------------------------------- HTTP


def http_request(method: str, url: str, payload: dict | None = None, timeout: float = 10.0):
    data = json.dumps(payload).encode() if payload is not None else None
    request = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"content-type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read().decode()
            return response.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode()
        try:
            body = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            body = {"detail": raw}
        return exc.code, body


def wait_until(predicate, timeout: float, what: str, interval: float = 0.5):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for {what}; last={last!r}")


def say(title: str) -> None:
    print(f"\n\033[1m== {title} ==\033[0m")


def show(label: str, value) -> None:
    print(f"-- {label}: {json.dumps(value, indent=2, ensure_ascii=False)[:2000]}")


# ------------------------------------------------------------- table helpers


def retag(table: dict, version: str) -> dict:
    table = deepcopy(table)
    vhost = table["virtual_hosts"][0]
    headers = vhost.setdefault("response_headers_to_add", [])
    for rule in headers:
        header = rule.get("header", {})
        if header.get("key") == "x-route-version":
            header["value"] = version
            return table
    headers.append({"header": {"key": "x-route-version", "value": version}})
    return table


def make_broken(table: dict) -> dict:
    """A complete table that proto-validates but makes Envoy NACK: the /api
    route references a cluster absent from the bootstrap and validation is on.
    """

    table = deepcopy(table)
    table["validate_clusters"] = True
    for vhost in table["virtual_hosts"]:
        for route in vhost.get("routes", []):
            route_spec = route.get("route")
            if isinstance(route_spec, dict) and route_spec.get("cluster") == "demo_upstream":
                route_spec["cluster"] = BAD_CLUSTER
    return table


def envoy_version_header(ingress: str, path: str = "/healthz") -> str | None:
    """Return the x-route-version header Envoy adds, or None if unreachable."""

    try:
        request = urllib.request.Request(f"{ingress}{path}", method="GET")
        with urllib.request.urlopen(request, timeout=5) as response:
            return response.headers.get("x-route-version")
    except OSError as exc:
        print(f"   (Envoy ingress {ingress} unreachable: {exc})")
        return None


def wait_envoy_header(ingress: str, expected: str, timeout: float = 15.0) -> str:
    def predicate():
        header = envoy_version_header(ingress)
        return header if header == expected else None

    return wait_until(predicate, timeout, f"{ingress} serving {expected}")


# --------------------------------------------------------------------- flow


def create_trial(base: str, proxy: str, candidate: str, table: dict) -> dict:
    status, body = http_request(
        "POST",
        f"{base}/trials",
        {"proxy_id": proxy, "candidate_version": candidate, "table": table},
    )
    assert status == 200, f"create trial {candidate} failed: {status} {body}"
    print(f"   created trial {body['trial_id']} -> proxy={proxy} candidate={candidate}")
    return body


def wait_trial_gate(base: str, candidate: str, *, expect: str, timeout: float = 30.0) -> dict:
    def predicate():
        _status, body = http_request("GET", f"{base}/trials/active")
        trial = body.get("trial") if isinstance(body, dict) else None
        if trial and trial["candidate_version"] == candidate and trial["delivery"] == expect:
            return trial
        return None

    return wait_until(predicate, timeout, f"trial {candidate} delivery={expect}")


def promote_expect(base: str, candidate: str, expected_status: int) -> dict:
    status, body = http_request(
        "POST", f"{base}/trials/promote", {"candidate_version": candidate}
    )
    assert status == expected_status, (
        f"promote {candidate}: expected {expected_status}, got {status}: {body}"
    )
    print(f"   promote {candidate} -> HTTP {status} {body.get('detail', '')}")
    return body


def withdraw(base: str, candidate: str | None = None) -> dict:
    payload = {"candidate_version": candidate} if candidate else None
    status, body = http_request("POST", f"{base}/trials/withdraw", payload)
    assert status == 200, f"withdraw failed: {status} {body}"
    print(f"   withdrawn -> restored official {body.get('restored_version')}")
    return body


def proxy_view(base: str, proxy: str) -> dict:
    status, body = http_request("GET", f"{base}/proxies/{proxy}/versions")
    assert status == 200, f"proxy view failed: {status} {body}"
    return body


def wait_proxy_confirmed(base: str, proxy: str, version: str, timeout: float = 20.0) -> dict:
    """Poll the on-call view until ``proxy`` confirms ``version``; return it."""

    def predicate():
        view = proxy_view(base, proxy)
        return view if view.get("confirmed_version") == version else None

    return wait_until(predicate, timeout, f"{proxy} confirmed {version}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--proxy", default="edge-proxy-1")
    parser.add_argument("--other-proxy", default="edge-proxy-2")
    parser.add_argument("--ingress", default="http://127.0.0.1:10000")
    parser.add_argument("--ingress2", default="http://127.0.0.1:10001")
    parser.add_argument("--skip-envoy-checks", action="store_true")
    args = parser.parse_args()

    base = args.base_url.rstrip("/")
    stamp = time.strftime("%Y%m%d%H%M%S")
    cand_good = f"cand-good-{stamp}"
    cand_bad = f"cand-bad-{stamp}"
    cand_pre = f"cand-pre-{stamp}"
    cand_out = f"cand-out-{stamp}"
    official = f"official-{stamp}"

    # Wait for the control plane.
    wait_until(
        lambda: http_request("GET", f"{base}/healthz")[0] == 200,
        timeout=30,
        what="control plane healthz",
    )
    print(f"control plane at {base}")

    status, current = http_request("GET", f"{base}/route-table")
    assert status == 200, f"no route table: {status} {current}"
    official_base = current["table"]
    print(f"baseline official version: {current['version']}")
    view = proxy_view(base, args.proxy)
    print(f"baseline {args.proxy} confirmed: {view['confirmed_version']} connected={view['connected']}")
    assert view["connected"], (
        f"{args.proxy} is not connected to the control plane; is the Envoy service up?"
    )

    # ------------------------------------------------ 1. good trial -> promote
    say(f"1. trial {cand_good} on {args.proxy}, then promote")
    good_table = retag(official_base, cand_good)
    create_trial(base, args.proxy, cand_good, good_table)
    trial = wait_trial_gate(base, cand_good, expect="confirmed")
    print(f"   Envoy confirmed candidate on conn {trial['confirmed_connection_id']}; promotable={trial['promotable']}")
    assert trial["promotable"] is True

    if not args.skip_envoy_checks:
        header = wait_envoy_header(args.ingress, cand_good)
        print(f"   through {args.ingress}/healthz x-route-version={header}")

    promoted = promote_expect(base, cand_good, 200)
    assert promoted["version"] == cand_good
    status, cur = http_request("GET", f"{base}/route-table")
    assert cur["version"] == cand_good, cur
    print(f"   /route-table now serves official {cur['version']}")

    view = wait_proxy_confirmed(base, args.other_proxy, cand_good)
    print(f"   {args.other_proxy} confirmed {view['confirmed_version']}")
    if not args.skip_envoy_checks:
        header2 = wait_envoy_header(args.ingress2, cand_good)
        print(f"   through {args.ingress2}/healthz x-route-version={header2}")

    # --------------------------------------- 2. rejected trial cannot promote
    say(f"2. rejected trial {cand_bad} (unknown cluster) -> promote must 409, then withdraw")
    broken_table = make_broken(good_table)
    create_trial(base, args.proxy, cand_bad, broken_table)
    rejected = wait_trial_gate(base, cand_bad, expect="rejected", timeout=40)
    print(f"   Envoy NACK reason: {rejected['last_rejected_reason']}")
    assert "unknown cluster" in (rejected["last_rejected_reason"] or "")
    promote_expect(base, cand_bad, 409)
    withdraw(base, cand_bad)
    view = wait_proxy_confirmed(base, args.proxy, cand_good, timeout=15)
    print(f"   {args.proxy} confirmed after withdraw: {view['confirmed_version']}")
    promote_expect(base, cand_bad, 409)  # withdrawn -> still cannot promote

    # ------------------------------- 3. new official release preempts trial
    say(f"3. trial {cand_pre} preempted by official release {official}")
    pre_table = retag(good_table, cand_pre)
    create_trial(base, args.proxy, cand_pre, pre_table)
    wait_trial_gate(base, cand_pre, expect="confirmed")
    print("   candidate confirmed; now publishing a competing official version")

    official_table = retag(good_table, official)
    status, body = http_request(
        "POST",
        f"{base}/route-table",
        {"version": official, "table": official_table},
    )
    assert status == 200, f"official publish failed: {status} {body}"
    print(f"   published official {official}")

    def superseded():
        _s, body = http_request("GET", f"{base}/trials")
        for trial in body.get("trials", []):
            if trial["candidate_version"] == cand_pre:
                return trial if trial["status"] == "superseded" else None
        return None

    preempted = wait_until(superseded, timeout=15, what=f"{cand_pre} superseded")
    print(f"   trial status={preempted['status']} by={preempted['superseded_by']}")
    view = wait_proxy_confirmed(base, args.proxy, official)
    print(f"   {args.proxy} confirmed after preemption: {view['confirmed_version']}")
    if not args.skip_envoy_checks:
        header = wait_envoy_header(args.ingress, official)
        print(f"   through {args.ingress}/healthz x-route-version={header}")
    promote_expect(base, cand_pre, 409)

    # ------------------------------------------- 4. withdraw confirmed trial
    say(f"4. withdraw confirmed trial {cand_out} -> restored to {official}")
    out_table = retag(good_table, cand_out)
    create_trial(base, args.proxy, cand_out, out_table)
    wait_trial_gate(base, cand_out, expect="confirmed")
    withdraw(base, cand_out)
    view = wait_proxy_confirmed(base, args.proxy, official)
    print(f"   {args.proxy} confirmed after withdraw: {view['confirmed_version']}")
    if not args.skip_envoy_checks:
        header = wait_envoy_header(args.ingress, official)
        print(f"   through {args.ingress}/healthz x-route-version={header}")
    promote_expect(base, cand_out, 409)

    say("ALL TRIAL DEMO ASSERTIONS PASSED")
    print(json.dumps(http_request("GET", f"{base}/trials")[1], indent=2, ensure_ascii=False)[:4000])
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except AssertionError as exc:
        print(f"\nDEMO FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
