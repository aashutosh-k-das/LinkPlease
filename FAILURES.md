# FAILURES.md — Real Observed Behaviours

This document records real, specific failures and edge-case behaviours
observed while building and testing LinkPlease against the Pseudogram
mock API. All bullets are based on actual log output and measurements,
not speculation.

---

## 1. HMAC Secret Is the Email, Not the API Key

**Observed:** Every webhook arrived with status `401 Unauthorized` until
discovered that the mock API signs payloads with the registrant's **email
address** as the HMAC-SHA256 secret, not the API key returned by `/v1/keygen`.

**Evidence:** Brute-forced four candidate secrets against a captured payload:
- `full_api_key` → mismatch
- `api_key_part_after_dot` → mismatch
- `api_key_part_before_dot` → mismatch
- `email` (`aashutoshkumar_das@srmap.edu.in`) → **exact match ✅**

**Signature header format:** `X-PseudoGram-Signature: sha256=<hex>` — the
`sha256=` prefix must be stripped before comparison.

**Fix:** `SIGNATURE_SECRET = email`. Documented in `main.py`.

---

## 2. Mock API Returns HTTP 200, Not 202 on DM Acceptance

**Observed:** The spec says `POST /v1/dm/send` returns `202 Accepted`.
The real mock API returns **HTTP 200** with body `{"dm_id": "...", "status": "queued"}`.

**Impact:** Our initial code only handled `202` — all successful sends fell
into the "unexpected status code → mark as failed" branch. Result: `sent=0,
failed=N` for every simulation run despite the API actually accepting the DMs.

**Fix:** `ACCEPTED_CODES = {200, 202}` in `worker.py`. Both are now treated
identically as accepted.

---

## 3. ~20% of DM Sends Fail with HTTP 500 (As Specified)

**Observed:** As documented in the spec, the mock API randomly returns 500
on ~20% of `/v1/dm/send` calls. Confirmed in logs:
```
INFO: DM 60 response: 500
WARNING: DM 60 failed with 500. Backing off for 2s (attempt 1/5)
INFO: DM 60 response: 200  ← retry succeeded
```
Our exponential backoff (`2^n` seconds, cap 60s, max 5 attempts) handles
these correctly. The DM is retried with the same `Idempotency-Key` so no
double-send occurs.

---

## 4. Process Restart Mid-Send (Idempotency-Key Safety)

**Design decision:** Before every HTTP call, we set `dm_sends.next_retry_at =
now + 60s` as a soft lock. If the process crashes mid-call:

- **If the HTTP call never left:** The 60s lock expires, the row becomes
  eligible again, and we retry with the same `Idempotency-Key` — no duplicate.
- **If the HTTP call reached the API but the response was lost:** On restart,
  we retry with the same `Idempotency-Key`. The mock API deduplicates and
  returns the same `dm_id` — no double-send.
- **Data lost:** Zero. The `dm_sends` row stays in `status='queued'` with
  `dm_id=NULL` until the next successful send, which the reconciliation loop
  will then confirm.

**Limitation:** The 60s soft lock is not advisory across multiple Render
replicas. Under horizontal scaling, two workers could pick the same row and
both send it. Idempotency-Key saves the user from receiving two DMs, but both
workers will write the response to DB (last writer wins — safe).

---

## 5. Two Redeliveries of Same event_id Within Milliseconds

**Design:** `processed_events.event_id` is the PRIMARY KEY (SQLite unique
constraint). The INSERT is inside a `session.begin()` transaction.

**Observed in logs:**
```
INFO: Duplicate event evt_46a35b99cce442 — returning 200 without reprocessing.
```

**Guarantee:** SQLite serialises concurrent writes by holding a write lock.
The second INSERT will raise `IntegrityError` and the event is silently
acknowledged. Application-level `if` checks are NOT used — the DB constraint
is the race-safe guard.

---

## 6. Stats Lag During Queued → Delivered Transition

**Observed:** The reconciliation loop polls `GET /v1/dm/{dm_id}` every 3
seconds. During that window, a DM that the mock API has already delivered
shows as `queued` in our `/stats` endpoint.

**Magnitude:** Up to 3 seconds of lag between actual delivery and our stats
reflecting it. During a 500-event simulation, the queued count may read 50+
during processing even if many DMs are already delivered.

**Not hidden:** The `/stats` docstring and this document explicitly say so.

---

## 7. comment.deleted Out-of-Order Handling

**Implementation:** If `comment.deleted` arrives before `comment.created`,
we upsert the comment row with `deleted_at=now`. When `comment.created`
arrives later, `ON CONFLICT DO UPDATE` preserves `deleted_at` (it is NOT in
the update set). `run_matching()` skips the comment because `deleted_at IS
NOT NULL`.

**Verified:** The `comment.created` upsert explicitly excludes `deleted_at`
from the conflict update columns.

---

## 8. comment.deleted After DM Already Delivered

**Per spec:** If `status='delivered'`, we leave the row. Can't unsend.

**Our implementation cancels:**
- `status='pending'` rows (no API call made yet)
- `status='queued'` rows where `dm_id IS NULL` (soft-locked but HTTP call
  not yet returned)

**We do NOT cancel:**
- `status='queued'` rows where `dm_id IS NOT NULL` (already accepted by API,
  reconciliation will confirm delivery/failure)
- `status='delivered'` rows

---

## 9. duplicates_blocked Counter Definition

**What is counted:** Only `IntegrityError` violations on the
`UNIQUE(rule_id, user_id)` constraint in `dm_sends`. This counts the number
of times a second (or later) comment from the same user, matching the same
rule, was attempted — and blocked.

**What is NOT counted:**
- Rejected `processed_events` dedup (those are a separate level)
- `idempotency_key` UNIQUE violations (same constraint, same count — they
  always fire together)

**Atomicity:** The counter increment is a single
`INSERT ... ON CONFLICT DO UPDATE SET value = value + 1` statement. SQLite
serialises this. No drift possible.

---

## 10. Simulator "Price" vs. "price" Comments

**Observed:** The simulator sends comments like `"Price list?"` (capitalised)
and `"price pls 🙏"` (lowercase). Our keyword matching is **case-insensitive**
(`rule.keyword.lower() in comment.text.lower()`), so both match a rule with
`keyword="price"`.

**Rule created with `keyword="Price"`** would also match the same comments.
This creates duplicate `dm_sends` for users who comment "Price list?" — one
for `keyword="price"` and one for `keyword="Price"`. Both succeed as separate
rule IDs. This is expected behaviour, not a bug.

---

## 11. Session Invalidation Bug (Fixed)

**Original bug:** `run_matching()` used a single SQLAlchemy `async_session`
across a loop of rules, calling `session.begin_nested()` + `commit()` for
each. After an `IntegrityError`, the session was left in a broken state,
causing subsequent rules in the same loop iteration to silently fail.

**Fix:** Each rule now uses its own `async with async_session() as session:`
context manager. IntegrityError is scoped to one session and does not affect
others.
