#!/usr/bin/env bash
# Self-test: drive the NFS write-back drills against a live server and assert.
# Usage: BASE=http://127.0.0.1:8000 ./scripts/selftest.sh
set -euo pipefail
BASE="${BASE:-http://127.0.0.1:8000}"

echo "== GET $BASE/stats (cap and usage are reported) =="
curl -sS "$BASE/stats" | python3 -m json.tool

echo
echo "== POST $BASE/exercise/run (restart + two-segment COMMIT drill) =="
run_resp=$(curl -sS -X POST "$BASE/exercise/run")
echo "$run_resp" | python3 -m json.tool
echo "$run_resp" | python3 -c '
import json, sys
r = json.load(sys.stdin)
assert r["disk_matches_source"], "disk content does not match /docs"
assert not r["client_pending_after"], "client still has pending blocks"
assert not r["server_dirty_after"], "server still has dirty blocks"
assert len(r["segments"]) == 2, "expected two flush segments"
assert r["segments"][0]["commit_verifier_changed"], "seg1 must see verifier change"
assert r["segments"][1]["rewritten"], "seg2 must still rewrite pre-restart blocks"
print("SELFTEST OK: restart survived, two-segment flush rewrote and persisted all blocks")
'

echo
echo "== POST $BASE/exercise/cache (bounded-cache, cap adjustment, fault drill) =="
cache_resp=$(curl -sS -X POST "$BASE/exercise/cache")
echo "$cache_resp" | python3 -m json.tool
echo "$cache_resp" | python3 -c '
import json, sys
r = json.load(sys.stdin)
assert r["all_checks_passed"], "cache drill check failed: " + str(
    [k for k, v in r["checks"].items() if not v])
print("SELFTEST OK: bounded-cache drill passed all", len(r["checks"]), "checks")
'

echo
echo "== manual fault-then-recommit scenario via raw HTTP =="
python3 - "$BASE" <<'PY'
import json
import sys
import urllib.request

BASE = sys.argv[1]


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


blk = (b"\x7d" * 128).hex()
call("POST", "/admin/reset")
call("POST", "/admin/fault", {"fail_flush": False})
# cache cap of 1, then two blocks: block 5 is evicted to disk, block 6 cached
call("POST", "/nfs/cache-limit", {"cache_limit": 1})
w5 = call("POST", "/nfs/write",
          {"block_no": 5, "data_hex": blk, "stable_how": "UNSTABLE"})[1]
w6 = call("POST", "/nfs/write",
          {"block_no": 6, "data_hex": blk, "stable_how": "UNSTABLE"})[1]
assert w6["evicted_to_disk"] == [5], w6
assert w6["cache"]["used"] == 1, w6

# turn the disk fault on: a third (new) block needs an eviction flush -> 500,
# the cached block 6 must survive untouched
call("POST", "/admin/fault", {"fail_flush": True})
status, body = call("POST", "/nfs/write",
                    {"block_no": 7, "data_hex": blk, "stable_how": "UNSTABLE"})
assert status == 500, (status, body)
stats = call("GET", "/stats")[1]
assert stats["dirty_blocks"] == [6], stats
assert stats["cache_limit"] == 1, stats

# fault cleared: the previously unflushed block 6 still commits
call("POST", "/admin/fault", {"fail_flush": False})
commit = call("POST", "/nfs/commit", {"from_block": 5, "to_block": 7})[1]
assert commit["persisted"] == [5, 6], commit
# re-send the same COMMIT: both blocks confirmed again (idempotent)
again = call("POST", "/nfs/commit", {"from_block": 5, "to_block": 7})[1]
assert again["persisted"] == [5, 6], again
print("SELFTEST OK: flush failure failed the new write, old dirty block recommitted")
PY

echo
echo "ALL SELFTESTS PASSED"
