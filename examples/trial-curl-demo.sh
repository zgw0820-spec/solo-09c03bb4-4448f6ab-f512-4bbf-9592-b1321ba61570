#!/usr/bin/env bash
# Trial (canary) API walkthrough against a running Docker Compose stack:
#
#   docker compose up --build -d
#   bash examples/trial-curl-demo.sh
#
# Creates a candidate for edge-proxy-1, watches it confirm, promotes it, then
# shows rejection/withdraw and preemption by a new official release.  Needs
# curl and python3 (JSON construction/parsing only).
set -euo pipefail

BASE=${BASE:-http://localhost:8000}
PROXY=${PROXY:-edge-proxy-1}
OTHER=${OTHER:-edge-proxy-2}
INGRESS=${INGRESS:-http://localhost:10000}
INGRESS2=${INGRESS2:-http://localhost:10001}
TS=$(date +%Y%m%d%H%M%S)
CAND="cand-curl-${TS}"
CAND_BAD="cand-curl-bad-${TS}"
CAND_PRE="cand-pre-${TS}"
OFFICIAL="official-curl-${TS}"
RUN_DIR=$(mktemp -d)
trap 'rm -rf "$RUN_DIR"' EXIT

say() { printf '\n\033[1m%s\033[0m\n' "$*"; }

# build_trial_payload LABEL [broken] -> full POST /trials JSON on stdout,
# derived from the current official table with the version header retagged.
build_trial_payload() {
  local label=$1 broken=${2:-false}
  curl -s "$BASE/route-table" > "$RUN_DIR/current.json"
  LABEL="$label" BROKEN="$broken" RUN_DIR="$RUN_DIR" PROXY_ID="$PROXY" python3 - <<'PY'
import json, os, copy
with open(os.path.join(os.environ["RUN_DIR"], "current.json")) as fh:
    doc = json.load(fh)
label = os.environ["LABEL"]
broken = os.environ["BROKEN"] == "true"
table = copy.deepcopy(doc["table"])
vhost = table["virtual_hosts"][0]
headers = vhost.setdefault("response_headers_to_add", [])
for rule in headers:
    header = rule.get("header", {})
    if header.get("key") == "x-route-version":
        header["value"] = label
        break
else:
    headers.append({"header": {"key": "x-route-version", "value": label}})
if broken:
    table["validate_clusters"] = True
    for vh in table["virtual_hosts"]:
        for route in vh.get("routes", []):
            spec = route.get("route")
            if isinstance(spec, dict) and spec.get("cluster") == "demo_upstream":
                spec["cluster"] = "cluster-that-does-not-exist"
print(json.dumps({"proxy_id": os.environ["PROXY_ID"],
                  "candidate_version": label, "table": table}))
PY
}

post_trial() { # $1 label  $2 broken(true|false)
  build_trial_payload "$1" "$2" \
    | curl -s -X POST "$BASE/trials" -H 'content-type: application/json' --data @-
}

wait_gate() { # $1 candidate  $2 expected delivery (confirmed|rejected)
  local cand=$1 want=$2 line
  for _ in $(seq 1 80); do
    line=$(curl -s "$BASE/trials/active" | python3 -c '
import json, sys
t = json.load(sys.stdin).get("trial")
if t:
    print(t["candidate_version"], t["delivery"], str(t["promotable"]).lower())
')
    echo "  trial status: $line"
    if [[ "$line" == "$cand $want"* ]]; then
      return 0
    fi
    sleep 0.5
  done
  echo "timed out waiting for $cand delivery=$want" >&2
  return 1
}

promote_expect_http() { # $1 candidate  $2 expected http status
  local cand=$1 want=$2 body code
  body=$(mktemp)
  code=$(curl -s -o "$body" -w '%{http_code}' -X POST "$BASE/trials/promote" \
    -H 'content-type: application/json' -d "{\"candidate_version\":\"$cand\"}")
  echo "  promote $cand -> HTTP $code: $(cat "$body")"
  rm -f "$body"
  [[ "$code" == "$want" ]]
}

say "0. baseline: official table and the trial proxy's confirmed version"
curl -s "$BASE/route-table" | python3 -c 'import json,sys; d=json.load(sys.stdin); print("official:", d["version"])'
curl -s "$BASE/proxies/$PROXY/versions" | python3 -m json.tool

say "1. create trial $CAND for $PROXY (complete table; candidate goes only to it)"
post_trial "$CAND" false | python3 -c 'import json,sys; t=json.load(sys.stdin); print("created", t["trial_id"], t["candidate_version"], "status", t["status"])'

say "2. wait for the real Envoy to ACK the candidate on its current connection"
wait_gate "$CAND" confirmed

say "3. the trial proxy serves the candidate (response header via Envoy :10000)"
curl -s -D- "$INGRESS/healthz" -o /dev/null | grep -i '^x-route-version:' || true

say "4. promote by candidate version -> it becomes the official current release"
promote_expect_http "$CAND" 200
sleep 2
echo "  $OTHER (:10001) now serves the same promoted version:"
curl -s -D- "$INGRESS2/healthz" -o /dev/null | grep -i '^x-route-version:' || true
curl -s "$BASE/versions" | python3 -c 'import json,sys; d=json.load(sys.stdin); print("current:", d["current_version"], "| history:", [v["version"] for v in d["versions"]])'

say "5. a rejected candidate cannot be promoted; withdraw restores the official"
post_trial "$CAND_BAD" true >/dev/null
wait_gate "$CAND_BAD" rejected
curl -s "$BASE/trials/active" | python3 -c 'import json,sys; t=json.load(sys.stdin)["trial"]; print("  NACK reason:", t["last_rejected_reason"])'
promote_expect_http "$CAND_BAD" 409
curl -s -X POST "$BASE/trials/withdraw" -H 'content-type: application/json' \
  -d "{\"candidate_version\":\"$CAND_BAD\"}" \
  | python3 -c 'import json,sys; d=json.load(sys.stdin); print("  withdrawn; restored official:", d["restored_version"])'
promote_expect_http "$CAND_BAD" 409

say "6. a new official release preempts a live trial"
post_trial "$CAND_PRE" false >/dev/null
wait_gate "$CAND_PRE" confirmed
curl -s "$BASE/route-table" > "$RUN_DIR/current2.json"
LABEL="$OFFICIAL" RUN_DIR="$RUN_DIR" python3 - <<'PY'
import json, os
with open(os.path.join(os.environ["RUN_DIR"], "current2.json")) as fh:
    table = json.load(fh)["table"]
for rule in table["virtual_hosts"][0].setdefault("response_headers_to_add", []):
    header = rule.get("header", {})
    if header.get("key") == "x-route-version":
        header["value"] = os.environ["LABEL"]
json.dump({"version": os.environ["LABEL"], "table": table},
          open(os.path.join(os.environ["RUN_DIR"], "publish.json"), "w"))
PY
curl -s -X POST "$BASE/route-table" -H 'content-type: application/json' \
  --data @"$RUN_DIR/publish.json" \
  | python3 -c 'import json,sys; print("  published official:", json.load(sys.stdin)["version"])'
sleep 1
curl -s "$BASE/trials" | python3 -c '
import json,sys
for t in json.load(sys.stdin)["trials"]:
    if t["candidate_version"].startswith("cand-pre"):
        print("  preempted:", t["candidate_version"], t["status"], "by", t["superseded_by"])'
promote_expect_http "$CAND_PRE" 409

say "7. query surfaces after the walkthrough"
curl -s "$BASE/proxies" | python3 -c '
import json,sys
for p in json.load(sys.stdin)["proxies"]:
    t = p.get("trial") or {}
    print(" ", p["proxy_id"], "connected=" + str(p["connected"]),
          "confirmed=" + str(p["confirmed_version"]),
          "latest_trial=" + str(t.get("candidate_version")) + "/" + str(t.get("status")))'

say "done. The assertion-checked version is: python3 scripts/trial_demo.py"
