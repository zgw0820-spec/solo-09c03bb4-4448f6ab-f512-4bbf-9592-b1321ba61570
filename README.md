# Route release control plane (Envoy v3 RDS over gRPC)

A small control plane that publishes **route tables** as complete
`envoy.config.route.v3.RouteConfiguration` objects over Envoy's v3 RDS gRPC
stream, and answers the on-call questions:

> For a given ingress proxy, what version did it last confirm, what was the
> last version it rejected and why?
>
> Can I send a *candidate* routing table to **one** Envoy first, watch it
> confirm, and only then promote that candidate so every other entrance gets
> the same config?

## Two release paths

1. **Official releases** (`POST /route-table`, `POST /demo/publish`) — a new
   complete table becomes the current official version and is fanned out to
   every connected proxy.  Version history is queryable at `GET /versions`.
2. **Trial / canary releases** (`POST /trials`) — fill in a proxy id, a
   candidate version number and a complete route table.  At most one trial is
   active at a time and the candidate is sent **only** to the named proxy.
   * While the trial is active, a reconnecting target is resent the candidate
     (trial resume), not the official table.
   * `GET /trials/active` reports the live gate `promotable` /
     `confirmed_on_current_connection`.
   * `POST /trials/promote {"candidate_version": "..."}` succeeds **only** when
     the target ACKed the candidate on the connection that is live right now.
     Promotion registers the candidate table as the official current version
     (same version number, same table) and fans it out to every other proxy;
     the trial target already runs it.
   * A candidate that is still `pending` or was `rejected` returns HTTP 409 and
     cannot be promoted.
   * `POST /trials/withdraw` invalidates the trial and restores the target to
     the official table current at that moment.
   * Publishing a new official release while a trial is active **preempts** it
     (`status: superseded`, `superseded_by: <version>`); the target receives the
     new official table with everyone else.
   * Withdrawal and preemption drop the trial's outstanding receipts, so a late
     ACK/NACK can never revive the candidate.  An invalidated trial can never be
     promoted — even if promotion/withdraw/publish interleave — but the same
     version label may be used by a brand-new trial.

The ordinary semantics are unchanged: a NACK never advances the confirmed
version; receipts are matched by (live stream, nonce); late receipts on old
connections are ignored; per-proxy pending sets are capped; reconnect catches
up on the current version in one hop; ACKs can never move a confirmation
backwards.  Delivery ordering uses a per-response monotonic token, which lets
an explicit trial withdrawal legitimately roll a proxy back to an older
official table while still blocking stale out-of-order ACKs.

## Run with Docker Compose

```bash
docker compose up --build -d
# control plane HTTP:  http://localhost:8000/docs
# gRPC RDS:             localhost:18000
# Envoy edge-proxy-1 (trial target): ingress http://localhost:10000  admin http://localhost:9901
# Envoy edge-proxy-2 (fan-out peer): ingress http://localhost:10001  admin http://localhost:9902
```

Both Envoys register as `edge-proxy-1` / `edge-proxy-2` (see
`envoy/envoy.yaml` and `envoy/envoy-edge2.yaml`) and fetch `local_route` over
gRPC RDS from the `control-plane` service.  The control plane seeds official
version `v0` on startup.

## Try the trial API

The fastest walkthrough is the assertion-checked script, which drives the
whole flow against the two real Envoys (good trial → promote → second Envoy
catches up; Envoy NACK of a broken candidate; withdraw; preemption by a new
official release):

```bash
docker compose up --build -d
python3 scripts/trial_demo.py          # stdlib only; uses http://127.0.0.1:8000
```

A copy-paste curl version is at `examples/trial-curl-demo.sh`, and the
individual requests (including full candidate tables) are in
`examples/trial-requests.http` (VS Code REST Client).  Manual steps:

```bash
# baseline
curl -s localhost:8000/route-table | jq .version
curl -s localhost:8000/proxies/edge-proxy-1/versions | jq

# start a trial for the one canary Envoy (table = complete RouteConfiguration)
curl -s -X POST localhost:8000/trials -H 'content-type: application/json' -d '{
  "proxy_id": "edge-proxy-1",
  "candidate_version": "cand-1",
  "table": {
    "name": "local_route",
    "virtual_hosts": [{
      "name": "demo", "domains": ["*"],
      "response_headers_to_add": [
        {"header": {"key": "x-route-version", "value": "cand-1"}}
      ],
      "routes": [
        {"name": "healthz", "match": {"prefix": "/healthz"},
         "direct_response": {"status": 200, "body": {"inline_string": "ok\n"}}},
        {"name": "api", "match": {"prefix": "/api"},
         "route": {"cluster": "demo_upstream", "prefix_rewrite": "/upstream"}}
      ]
    }]
  }
}' | jq

# poll until "promotable": true (real Envoy ACKed on its current connection)
curl -s localhost:8000/trials/active | jq .trial

# the canary actually serves cand-1; edge-proxy-2 is still on v0
curl -s -D- localhost:10000/healthz -o /dev/null | grep -i x-route-version
curl -s -D- localhost:10001/healthz -o /dev/null | grep -i x-route-version

# pending/rejected candidates are refused (409); promote the confirmed one:
curl -s -X POST localhost:8000/trials/promote -H 'content-type: application/json' \
  -d '{"candidate_version":"cand-1"}' | jq

# now the official current is cand-1 and edge-proxy-2 receives the same config
curl -s localhost:8000/route-table | jq .version
sleep 2
curl -s -D- localhost:10001/healthz -o /dev/null | grep -i x-route-version

# withdraw a trial (or publish a new official version) to invalidate it and
# move the trial proxy back to the official table:
curl -s -X POST localhost:8000/trials/withdraw -H 'content-type: application/json' \
  -d '{"candidate_version":"cand-1"}'
curl -s localhost:8000/trials | jq
```

A candidate that references a cluster absent from the Envoy bootstrap with
`"validate_clusters": true` makes Envoy NACK; the trial view then shows
`delivery: "rejected"` with Envoy's `route: unknown cluster '...'` detail and
promotion stays blocked until the trial is withdrawn.  The scripted demo
covers this too.

## Run locally without Docker

```bash
bash scripts/run-local.sh          # needs `envoy` on PATH (v1.35.0 tested)
```

The script rewrites the compose service name `control-plane` to `127.0.0.1`
in temporary copies of both Envoy configs and starts the control plane plus
`edge-proxy-1` (:10000/:9901) and `edge-proxy-2` (:10001/:9902).  Logs land in
`.run/`.

The original one-proxy NACK/slow/reconnect demo still works:

```bash
python3 -m scripts.demo --base-url http://127.0.0.1:8000
```

## Slow proxy, cap and catch-up

The cap is per proxy (`MAX_PENDING_VERSIONS_PER_PROXY`, default 2).  With Envoy
frozen (`kill -STOP <envoy-pid>`) and several releases published, the proxy's
`pending_versions` stays at the cap (`superseded_count` grows), while a healthy
proxy reaches the newest version.  After thaw/reconnect the proxy is resent only
the current version and catches up in one hop.

## Tests

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt pytest httpx
.venv/bin/python -m pytest tests -q
```

35 tests cover:

* the state machine — ACK/NACK, cap, supersede, stale and duplicate receipts,
  monotonic confirmation, disconnect cleanup;
* the real gRPC stream — multi-proxy fan-out, slow-proxy isolation, reconnect
  catch-up, late receipt from an old connection;
* the HTTP API — validation, version conflicts, on-call view shape;
* the trial flow (`tests/test_trial.py`, 15 tests) — target-only delivery and
  isolation from official history; promotion gates for pending/rejected and
  current-connection confirmation; reconnect resend of the candidate followed
  by promotion and fan-out to a second proxy; withdraw restore with rollback
  ACK; preemption by an official publish dropping outstanding candidate
  receipts; no-recovery after invalidation plus reuse of the version label in a
  fresh trial; promote/withdraw interleaving; HTTP status codes; and real RDS
  stream scenarios for **reconnect-with-pending-confirmation** and
  **trial-superseded-by-official-release**, plus real-stream withdraw and
  Envoy-style NACK.

## Endpoints

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/healthz`, `/upstream` | liveness; demo backend |
| `GET` | `/route-table` | current **official** table + version |
| `POST` | `/route-table` | publish `{"table": {...}, "version": "..."}` (preempts any active trial) |
| `GET` | `/versions` | official release history, current flagged |
| `GET` | `/proxies` | every proxy with confirmed/rejected/pending + latest `trial` |
| `GET` | `/proxies/{id}` | full per-proxy state (includes latest `trial`) |
| `GET` | `/proxies/{id}/versions` | stable on-call view (confirmed/rejected/pending/connected) |
| `POST` | `/trials` | start the one active trial `{proxy_id, candidate_version, table}` (alias `POST /trial`) |
| `GET` | `/trials` | all trials (history + active) |
| `GET` | `/trials/active` | active trial with live `promotable` gate (`{"trial": ...}`; alias `GET /trial/active`) |
| `POST` | `/trials/promote` | promote `{"candidate_version": "..."}` (409 unless confirmed on the current connection; 404 unknown; alias `POST /trial/promote`) |
| `POST` | `/trials/withdraw` | withdraw `{"candidate_version"?: "..."}`; restores the official table (alias `POST /trial/withdraw`) |
| `POST` | `/demo/publish?version=&broken=` | demo helper |

## Layout

```
app/state.py        version catalog, per-proxy receipts, mailbox, trial state machine
app/routes.py       RouteConfiguration proto-JSON helpers, default/broken tables, header retag
app/rds_service.py v3 RDS StreamRoutes servicer (per-stream mailbox + receipt drain)
app/main.py         FastAPI HTTP surface (official + trial endpoints)
app/server.py       entrypoint: gRPC server + uvicorn in one process (Docker CMD)
envoy/envoy.yaml            Compose Envoy for edge-proxy-1 (:10000/:9901)
envoy/envoy-edge2.yaml      Compose Envoy for edge-proxy-2 (:10001/:9902)
docker-compose.yml          control-plane + two Envoys
scripts/trial_demo.py       assertion-checked end-to-end trial walkthrough (stdlib)
scripts/demo.py             original NACK/slow/reconnect demo (synthetic RDS clients)
examples/trial-curl-demo.sh curl walkthrough of the trial flow
examples/trial-requests.http  REST Client requests for the trial flow
tests/              state-machine, HTTP and real-gRPC tests (synthetic xDS client)
```
