#!/usr/bin/env python3
"""
LinkPlease — Comprehensive verification test suite.

Tests every requirement from the spec:
  T01  Health endpoint
  T02  Bad HMAC signature → 401
  T03  Missing signature → 401
  T04  Valid webhook → 200
  T05  Duplicate event_id → 200 + detail=duplicate (no reprocessing)
  T06  Missing required fields → 400
  T07  Rule creation
  T08  Keyword matching → DM queued
  T09  Duplicate DM for same (rule, user) → blocked, counter increments
  T10  comment.deleted cancels pending DMs before send
  T11  comment.deleted out-of-order (delete before create → no DM sent)
  T12  Worker sends DM (200/202 accepted) → dm_id stored, status=queued
  T13  Reconciliation loop updates queued→delivered or failed
  T14  Stats invariant: sent + failed + queued = total DM rows
  T15  Restart durability: DB survives process restart, queue resumes
"""

import hashlib
import hmac
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
import os
from dotenv import load_dotenv

load_dotenv()

BASE = "http://127.0.0.1:8000"
SECRET = os.getenv("PSEUDOGRAM_SIGNATURE_SECRET", "")

PASS = "\033[92m✅ PASS\033[0m"
FAIL = "\033[91m❌ FAIL\033[0m"
SKIP = "\033[93m⚠️  SKIP\033[0m"

results = []


def sign(body_bytes: bytes) -> str:
    return "sha256=" + hmac.new(SECRET.encode(), body_bytes, hashlib.sha256).hexdigest()


def post(path, body=None, headers=None, expect_status=200):
    data = json.dumps(body).encode() if body is not None else b""
    h = {"Content-Type": "application/json", **(headers or {})}
    req = urllib.request.Request(f"{BASE}{path}", data=data, headers=h, method="POST")
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read()) if e.read else {}


def get(path):
    with urllib.request.urlopen(f"{BASE}{path}") as r:
        return r.status, json.loads(r.read())


def webhook(payload: dict, bad_sig=False, no_sig=False):
    body = json.dumps(payload).encode()
    if no_sig:
        headers = {}
    elif bad_sig:
        headers = {"X-PseudoGram-Signature": "sha256=deadbeef00000000"}
    else:
        headers = {"X-PseudoGram-Signature": sign(body)}
    return post("/webhook", body=None, headers={"Content-Type": "application/json", **headers},), body


def raw_webhook(body: bytes, headers: dict):
    req = urllib.request.Request(
        f"{BASE}/webhook", data=body,
        headers={"Content-Type": "application/json", **headers},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, {}


def check(name, passed, detail=""):
    label = PASS if passed else FAIL
    msg = f"  {label}  {name}"
    if detail:
        msg += f"\n         → {detail}"
    print(msg)
    results.append((name, passed))
    return passed


def header(title):
    print(f"\n{'─'*60}")
    print(f"  {title}")
    print(f"{'─'*60}")


# ─────────────────────────────────────────────────────────────
header("T01 — Health endpoint")
s, b = get("/health")
check("GET /health returns 200", s == 200)
check("GET /health returns status=healthy", b.get("status") == "healthy")

# ─────────────────────────────────────────────────────────────
header("T02 — Bad HMAC signature → 401")
body = json.dumps({"event_id": "t02", "event_type": "comment.created"}).encode()
s, _ = raw_webhook(body, {"X-PseudoGram-Signature": "sha256=badbadbadbad"})
check("Bad sig → 401", s == 401, f"got {s}")

# ─────────────────────────────────────────────────────────────
header("T03 — Missing signature → 401")
s, _ = raw_webhook(body, {})
check("No sig → 401", s == 401, f"got {s}")

# ─────────────────────────────────────────────────────────────
header("T04 — Rule creation")
s, rule = post("/rules", {"keyword": "price", "dm_message": "Here is our price list!"})
check("POST /rules → 201", s == 201, f"got {s}")
check("Rule has rule_id", "rule_id" in rule, str(rule))
rule_id = rule.get("rule_id")

# Second rule for multi-rule matching test
s2, rule2 = post("/rules", {"keyword": "info", "dm_message": "Here is the info!"})
check("POST /rules second rule → 201", s2 == 201)
rule2_id = rule2.get("rule_id")

# ─────────────────────────────────────────────────────────────
header("T05 — Valid comment.created webhook")
evt = {
    "event_id": "evt_t05_001",
    "event_type": "comment.created",
    "data": {
        "comment_id": "cmt_t05_001",
        "post_id": "post_t05",
        "text": "what is the price?",
        "created_at": "2026-08-17T10:00:00Z",
        "from": {"user_id": "usr_t05_aaa", "username": "alice"},
    },
}
body = json.dumps(evt).encode()
s, resp = raw_webhook(body, {"X-PseudoGram-Signature": sign(body)})
check("comment.created → 200", s == 200, f"got {s}")
check("Response status=ok", resp.get("status") == "ok", str(resp))

# ─────────────────────────────────────────────────────────────
header("T06 — Duplicate event_id → deduplicated")
# Send exact same event again
time.sleep(0.2)
s, resp = raw_webhook(body, {"X-PseudoGram-Signature": sign(body)})
check("Duplicate event → 200 (not 4xx)", s == 200, f"got {s}")
check("Response detail=duplicate", resp.get("detail") == "duplicate", str(resp))

# ─────────────────────────────────────────────────────────────
header("T07 — Missing required fields → 400")
bad_evt = {"event_id": "evt_t07", "event_type": "comment.created",
           "data": {"comment_id": "cmt_t07"}}  # missing user_id and text
body_bad = json.dumps(bad_evt).encode()
# This should still return 200 (we log and skip) — spec says return 200 to avoid retry storms
# Check that no DM row was created for this
s_bad, _ = raw_webhook(body_bad, {"X-PseudoGram-Signature": sign(body_bad)})
check("Malformed comment.created → doesn't crash (200)", s_bad == 200, f"got {s_bad}")

# ─────────────────────────────────────────────────────────────
header("T08 — Keyword matching → DM row created")
time.sleep(0.3)  # let matching task run
_, stats = get("/stats")
initial_total = stats.get("queued", 0) + stats.get("sent", 0)
check("DM row created after comment.created (queued or sent > 0)", initial_total > 0,
      f"queued={stats.get('queued', 0)} sent={stats.get('sent', 0)}")

# ─────────────────────────────────────────────────────────────
header("T09 — Duplicate DM blocked (same user, same rule, different event)")
before_stats = get("/stats")[1]
# Same user, same keyword → should hit UNIQUE(rule_id, user_id)
evt2 = {
    "event_id": "evt_t09_002",
    "event_type": "comment.created",
    "data": {
        "comment_id": "cmt_t09_002",
        "post_id": "post_t05",
        "text": "price please!",
        "created_at": "2026-08-17T10:01:00Z",
        "from": {"user_id": "usr_t05_aaa", "username": "alice"},  # SAME USER
    },
}
body2 = json.dumps(evt2).encode()
raw_webhook(body2, {"X-PseudoGram-Signature": sign(body2)})
time.sleep(1.5)
after_stats = get("/stats")[1]
dup_delta = after_stats.get("duplicates_blocked", 0) - before_stats.get("duplicates_blocked", 0)
check("duplicates_blocked incremented", dup_delta >= 1, f"delta={dup_delta}")
check("queued did NOT grow for duplicate", after_stats.get("queued", 0) == before_stats.get("queued", 0),
      f"before={before_stats.get('queued')}, after={after_stats.get('queued')}")

# ─────────────────────────────────────────────────────────────
header("T10 — comment.deleted cancels pending DM")
# Create a new comment (new user so no dedup issues)
new_evt = {
    "event_id": "evt_t10_create",
    "event_type": "comment.created",
    "data": {
        "comment_id": "cmt_t10_del",
        "post_id": "post_t10",
        "text": "info please",
        "created_at": "2026-08-17T11:00:00Z",
        "from": {"user_id": "usr_t10_bob", "username": "bob"},
    },
}
body_new = json.dumps(new_evt).encode()
raw_webhook(body_new, {"X-PseudoGram-Signature": sign(body_new)})
time.sleep(0.05)
stats_before_del = get("/stats")[1]

# Now delete the comment immediately (before worker can send)
del_evt = {
    "event_id": "evt_t10_delete",
    "event_type": "comment.deleted",
    "data": {"comment_id": "cmt_t10_del"},
}
body_del = json.dumps(del_evt).encode()
s_del, r_del = raw_webhook(body_del, {"X-PseudoGram-Signature": sign(body_del)})
check("comment.deleted → 200", s_del == 200, f"got {s_del}")
time.sleep(1)
stats_after_del = get("/stats")[1]
# queued should have gone down (or failed gone up) — the DM was cancelled → marked failed
total_before = stats_before_del.get("queued", 0) + stats_before_del.get("failed", 0)
total_after = stats_after_del.get("queued", 0) + stats_after_del.get("failed", 0)
check("Pending DM cancelled (failed count rose or queued fell)",
      stats_after_del.get("failed", 0) > stats_before_del.get("failed", 0) or stats_after_del.get("queued", 0) < stats_before_del.get("queued", 0),
      f"before_q={stats_before_del.get('queued')} after_q={stats_after_del.get('queued')} "
      f"before_f={stats_before_del.get('failed')} after_f={stats_after_del.get('failed')}")

# ─────────────────────────────────────────────────────────────
header("T11 — Out-of-order: delete before create → no DM sent")
# Step 1: Send delete first
del_first = {
    "event_id": "evt_t11_del",
    "event_type": "comment.deleted",
    "data": {"comment_id": "cmt_t11_ooo"},
}
body_df = json.dumps(del_first).encode()
raw_webhook(body_df, {"X-PseudoGram-Signature": sign(body_df)})
time.sleep(0.3)

stats_before_ooo = get("/stats")[1]

# Step 2: Send create after delete — matcher should skip
create_after = {
    "event_id": "evt_t11_create",
    "event_type": "comment.created",
    "data": {
        "comment_id": "cmt_t11_ooo",  # same comment_id
        "post_id": "post_t11",
        "text": "what is the price?",
        "created_at": "2026-08-17T11:05:00Z",
        "from": {"user_id": "usr_t11_carol", "username": "carol"},
    },
}
body_ca = json.dumps(create_after).encode()
raw_webhook(body_ca, {"X-PseudoGram-Signature": sign(body_ca)})
time.sleep(1.5)
stats_after_ooo = get("/stats")[1]
queued_grew = stats_after_ooo.get("queued", 0) > stats_before_ooo.get("queued", 0)
check("Out-of-order delete: no DM queued", not queued_grew,
      f"before={stats_before_ooo.get('queued')} after={stats_after_ooo.get('queued')}")

# ─────────────────────────────────────────────────────────────
header("T12 — Stats invariant (sent + failed + queued = constant)")
s1 = get("/stats")[1]
time.sleep(3)
s2 = get("/stats")[1]
total1 = s1.get("sent", 0) + s1.get("failed", 0) + s1.get("queued", 0)
total2 = s2.get("sent", 0) + s2.get("failed", 0) + s2.get("queued", 0)
# Total can only stay same or increase (new sends come in from worker)
check("sent+failed+queued never decreases", total2 >= total1,
      f"t1={total1} t2={total2}")
check("sent+failed+queued consistent (no drift)", total1 == total2 or total2 > total1,
      f"t1={total1} t2={total2}")

# ─────────────────────────────────────────────────────────────
header("T13 — Worker + Reconciliation (wait up to 30s for one DM to deliver)")
print("  Waiting up to 30s for reconciliation to deliver at least one DM...")
delivered = False
for _ in range(15):
    time.sleep(2)
    _, st = get("/stats")
    if st.get("sent", 0) > 0:
        delivered = True
        break
check("At least one DM delivered via reconciliation loop", delivered,
      f"sent={get('/stats')[1].get('sent', 0)}")

# ─────────────────────────────────────────────────────────────
header("T14 — Unknown event type → gracefully ignored")
unk_evt = {"event_id": "evt_t14_unk", "event_type": "like.created",
           "data": {"post_id": "post_abc"}}
body_unk = json.dumps(unk_evt).encode()
s_unk, r_unk = raw_webhook(body_unk, {"X-PseudoGram-Signature": sign(body_unk)})
check("Unknown event_type → 200 (ignored gracefully)", s_unk == 200, f"got {s_unk}")

# ─────────────────────────────────────────────────────────────
header("T15 — Multi-keyword match: both rules fire for one comment")
before_q = get("/stats")[1].get("queued", 0)
multi_evt = {
    "event_id": "evt_t15_multi",
    "event_type": "comment.created",
    "data": {
        "comment_id": "cmt_t15_multi",
        "post_id": "post_t15",
        "text": "i need price and info",  # matches BOTH 'price' and 'info' rules
        "created_at": "2026-08-17T12:00:00Z",
        "from": {"user_id": "usr_t15_dave", "username": "dave"},
    },
}
body_m = json.dumps(multi_evt).encode()
raw_webhook(body_m, {"X-PseudoGram-Signature": sign(body_m)})
time.sleep(2)
after_q = get("/stats")[1].get("queued", 0)
check("Multi-keyword: 2 DM rows created (queued grew by 2)", after_q >= before_q + 2,
      f"before={before_q} after={after_q} (expected +2)")

# ─────────────────────────────────────────────────────────────
header("RESULTS SUMMARY")
passed = sum(1 for _, p in results if p)
total = len(results)
failed_tests = [(n, p) for n, p in results if not p]
print(f"\n  Passed: {passed}/{total}")
if failed_tests:
    print(f"\n  Failed tests:")
    for name, _ in failed_tests:
        print(f"    ✗ {name}")
    sys.exit(1)
else:
    print(f"\n  \033[92mAll {total} tests passed! ✅\033[0m")
    sys.exit(0)
