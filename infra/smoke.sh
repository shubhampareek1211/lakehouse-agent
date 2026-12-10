#!/usr/bin/env bash
# Smoke test of a deployed Lakehouse Agent. Exit code = number of failed checks.
#
#   export PROJECT_ID=<gcp project>         (or SERVICE_URL=https://... to skip the gcloud lookup)
#   infra/smoke.sh            free checks + replay (replay reads agent_ops: wakes the SQL warehouse briefly)
#   infra/smoke.sh --live     also one live explore run (BILLABLE: Vertex LLM calls + warehouse)
#
# Checks: /health; front page (sets a session cookie) and static files; unknown stream purpose -> 400 and approve on
# a malformed run id -> 404 (both rejected before any Databricks call); /mcp without or with a wrong token -> 401;
# /mcp with MCP_TOKEN lists tools; /health?deep=1 (the app can reach Databricks: 503 means the warehouse is down,
# e.g. a stopped trial or billing); replay of the newest recorded run (SKIP on an empty History, e.g. a new
# workspace: make one run, then rerun). There are no passcodes (12/8). Tokens come from .env through a pipe
# (curl -H @- / --data @-), never as arguments or output.
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

LIVE=0
[[ "${1:-}" == --live ]] && LIVE=1
URL="${SERVICE_URL:-}"
if [[ -z "$URL" ]]; then
  URL="$("$GCLOUD" run services describe "$SERVICE" --region "$REGION" --project "$PROJECT_ID" \
    --format='value(status.url)')"
fi
[[ -n "$URL" ]] || die "no service URL"
URL="${URL%/}"
log "Smoke test $URL"
FAILS=0
OUT="$(mktemp)"; trap 'rm -f "$OUT"' EXIT   # response bodies only (no secrets are ever sent back)

CODE=""   # HTTP status of the last check
check() {  # check NAME EXPECTED_CODES CURL_ARGS... ; body lands in $OUT
  local name="$1" want="$2"; shift 2
  local code
  code="$(curl -sS -o "$OUT" -w '%{http_code}' --max-time 60 "$@" || true)"
  CODE="$code"
  if [[ " $want " == *" $code "* ]]; then
    log "PASS $name ($code)"
  else
    log "FAIL $name (got $code, want $want): $(head -c 300 "$OUT")"
    FAILS=$((FAILS + 1))
  fi
}

json_field() { python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(eval(sys.argv[2], {}, {"d": d}))' "$OUT" "$1"; }

# --- free: no Databricks, no LLM
check "health" "200" "$URL/health"
grep -q '"ok":true' "$OUT" || { log "FAIL health body"; FAILS=$((FAILS + 1)); }
check "front page" "200" "$URL/" -D "$OUT.headers"
grep -qi '^set-cookie: lh_session=s_' "$OUT.headers" || { log "FAIL front page sets no session cookie"; FAILS=$((FAILS + 1)); }
rm -f "$OUT.headers"
check "static app.js" "200" "$URL/static/app.js"
check "unknown stream purpose rejected" "400" -X POST "$URL/api/stream-ticket" -H 'Content-Type: application/json' \
  --data '{"purpose": "smoke-test"}'
check "approve on a malformed run id -> 404" "404" -X POST "$URL/api/runs/not-a-run/approve" \
  -H 'Content-Type: application/json' --data '{"artifact_hash": ""}'
MCP_INIT='{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"smoke","version":"0"}}}'
MCP_LIST='{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}'
check "/mcp without token -> 401" "401" -X POST "$URL/mcp" -H 'Content-Type: application/json' --data "$MCP_INIT"
check "/mcp wrong token -> 401" "401" -X POST "$URL/mcp/" -H 'Authorization: Bearer wrong-smoke-test' \
  -H 'Content-Type: application/json' --data "$MCP_INIT"
if env_has MCP_TOKEN; then
  # stdin via process substitution, not a pipe: check runs in this shell, so FAILS counts (macOS bash 3.2)
  check "/mcp with token: tools/list" "200" -X POST "$URL/mcp/" -H @- -H 'Content-Type: application/json' \
    -H 'Accept: application/json, text/event-stream' --data "$MCP_LIST" \
    < <(printf 'Authorization: Bearer '; env_value MCP_TOKEN; printf '\n')
  grep -q '"tools"' "$OUT" || { log "FAIL /mcp tools/list body has no tools"; FAILS=$((FAILS + 1)); }
else
  log "SKIP /mcp with token (MCP_TOKEN not in .env)"
fi

# --- Databricks reachable: SELECT 1 on the warehouse (wakes it briefly)
code="$(curl -sS -o "$OUT" -w '%{http_code}' --max-time 90 "$URL/health?deep=1" || true)"
case "$code" in
  200) log "PASS databricks reachable (deep health 200)" ;;
  404) log "SKIP databricks reachable (this revision has no /health?deep=1)" ;;
  503) log "FAIL databricks unavailable (503): $(json_field 'd.get("detail", d)' 2>/dev/null || head -c 300 "$OUT")"
       FAILS=$((FAILS + 1)) ;;
  *)   log "FAIL deep health (got $code): $(head -c 300 "$OUT")"; FAILS=$((FAILS + 1)) ;;
esac

# --- replay: public, reads agent_ops (warehouse)
check "history (replay list)" "200" "$URL/api/runs?limit=5"
HISTORY_CODE="$CODE"
RUN_ID="$(json_field 'd[0]["run_id"] if d else ""' 2>/dev/null || true)"
if [[ -n "$RUN_ID" ]]; then
  check "replay run $RUN_ID" "200" "$URL/api/runs/$RUN_ID"
  log "     events in replay: $(json_field 'len(d.get("events", []))' 2>/dev/null || echo '?')"
  check "run page $RUN_ID" "200" "$URL/runs/$RUN_ID"
elif [[ "$HISTORY_CODE" == 200 ]]; then
  log "SKIP replay: History is empty (new workspace: make one run, then rerun)"
else
  log "SKIP replay: History could not be read (see the failure above)"
fi

# --- live (billable, opt-in): one explore run end to end (Vertex + loopback MCP + Databricks)
if [[ "$LIVE" == 1 ]]; then
  Q="How many trips in March 2024 had a negative fare, and what share of all March trips is that?"
  check "stream ticket" "200" -X POST "$URL/api/stream-ticket" -H 'Content-Type: application/json' \
    --data '{"purpose": "explore"}'
  TICKET="$(json_field 'd["ticket"]' 2>/dev/null || true)"   # one-time, 60 s
  if [[ -n "$TICKET" ]]; then
    log "live explore run (streams up to 15 min)..."
    curl -sS -N --max-time 900 -G "$URL/api/explore" --data-urlencode "q=$Q" --data-urlencode "ticket=$TICKET" \
      > "$OUT" || true
    TYPES="$(sed -nE 's/^data: .*"type": "([a-z_]+)".*/\1/p' "$OUT" | sort | uniq -c | tr '\n' ' ')"
    log "     event types: $TYPES"
    if grep -q '"type": "error"' "$OUT" || ! grep -q '"type": "end"' "$OUT"; then
      log "FAIL live explore run: $(grep -m1 '"type": "error"' "$OUT" | head -c 400)"; FAILS=$((FAILS + 1))
    else
      log "PASS live explore run (see History for the recorded run)"
    fi
  fi
fi

log "$FAILS failed check(s)"
exit "$FAILS"
