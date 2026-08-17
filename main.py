"""
LinkPlease — Instagram automation service.

HMAC secret discovery: The mock API (pseudogram-api.onrender.com) signs webhook
payloads using HMAC-SHA256 with the registrant's email as the secret (not the
API key). The header is `X-PseudoGram-Signature: sha256=<hex>`.
This was discovered empirically: the API key produced no match but the email did.
Document in FAILURES.md.
"""

import asyncio
import datetime
import hashlib
import hmac
import json
import logging
import os
from contextlib import asynccontextmanager
from typing import Any, Dict
from dotenv import load_dotenv

load_dotenv()

from fastapi import FastAPI, Request, HTTPException, status
from pydantic import BaseModel
from sqlalchemy import select, update, func, text
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import IntegrityError

from database import init_db, async_session
from models import Rule, ProcessedEvent, Comment, DMSend, StatsCounter
from worker import worker_loop, reconciliation_loop

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("linkplease.main")

API_KEY = os.getenv(
    "PSEUDOGRAM_API_KEY",
    "YWFzaHV0b3Noa3VtYXJfZGFzQHNybWFwLmVkdS5pbg.ca35bded3f3bd6490a61",
)

# IMPORTANT: Mock API signs with the registrant EMAIL, not the API key.
# Observed empirically — see FAILURES.md.
SIGNATURE_SECRET = os.getenv(
    "PSEUDOGRAM_SIGNATURE_SECRET",
    "aashutoshkumar_das@srmap.edu.in",
)

_background_tasks: list[asyncio.Task] = []


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Initializing database...")
    await init_db()

    logger.info("Starting background tasks...")
    worker_task = asyncio.create_task(worker_loop(), name="worker_loop")
    reconciliation_task = asyncio.create_task(reconciliation_loop(), name="reconciliation_loop")
    _background_tasks.extend([worker_task, reconciliation_task])

    yield

    logger.info("Stopping background tasks...")
    for task in _background_tasks:
        task.cancel()
    await asyncio.gather(*_background_tasks, return_exceptions=True)
    _background_tasks.clear()


app = FastAPI(title="LinkPlease", lifespan=lifespan)


# ---------------------------------------------------------------------------
# Matching helper — called as a background asyncio task after webhook ACK
# ---------------------------------------------------------------------------

async def run_matching(comment_id: str) -> None:
    """
    Case-insensitive keyword match against all rules.

    DEDUP STRATEGY: We attempt INSERT with idempotency_key=f"{rule_id}:{user_id}".
    If the UNIQUE(rule_id, user_id) or UNIQUE(idempotency_key) constraint fires,
    we catch IntegrityError and increment `duplicates_blocked`. We do NOT do a
    SELECT-first check — that would have a race condition under concurrent delivery
    of the same event_id.

    CONCURRENCY NOTE: The processed_events unique constraint prevents the same
    event from being processed twice. But two different events for the same
    (rule, user) pair will both hit this function — the second one loses on the
    UNIQUE constraint in dm_sends and is counted as duplicates_blocked.

    OUT-OF-ORDER DELETED: If comment.deleted arrived before comment.created, the
    comment row will have deleted_at set. We skip matching in that case.
    """
    try:
        # Fetch comment in one session
        async with async_session() as session:
            res = await session.execute(
                select(Comment).where(Comment.comment_id == comment_id)
            )
            comment = res.scalar_one_or_none()

        if not comment:
            logger.warning(f"run_matching: comment {comment_id} not found in DB.")
            return

        if comment.deleted_at is not None:
            # comment.deleted arrived (or was processed) before we got here.
            # Per spec, we hold the deleted marker and check here — no DM sent.
            logger.info(f"Comment {comment_id} is deleted — skipping matching.")
            return

        # Fetch rules in one session
        async with async_session() as session:
            res = await session.execute(select(Rule))
            rules = res.scalars().all()

        for rule in rules:
            if rule.keyword.lower() not in comment.text.lower():
                continue

            idempotency_key = f"{rule.rule_id}:{comment.user_id}"

            # Each rule uses its own session+transaction to keep IntegrityError
            # scoped — a failure on one rule must not roll back others.
            async with async_session() as session:
                try:
                    async with session.begin():
                        dm_send = DMSend(
                            rule_id=rule.rule_id,
                            user_id=comment.user_id,
                            comment_id=comment.comment_id,
                            idempotency_key=idempotency_key,
                            status="pending",
                            attempt_count=0,
                            next_retry_at=datetime.datetime.utcnow(),
                            created_at=datetime.datetime.utcnow(),
                            updated_at=datetime.datetime.utcnow(),
                        )
                        session.add(dm_send)
                    logger.info(
                        f"Scheduled DM: rule={rule.rule_id}, user={comment.user_id}"
                    )
                except IntegrityError:
                    # UNIQUE(rule_id, user_id) or UNIQUE(idempotency_key) violated.
                    # The DB constraint is the real guard — not an app-level check.
                    logger.info(
                        f"Duplicate blocked: rule={rule.rule_id}, user={comment.user_id}"
                    )
                    # Atomically increment duplicates_blocked counter
                    async with async_session() as cnt_session:
                        await cnt_session.execute(
                            text(
                                "INSERT INTO stats_counters (key, value) VALUES "
                                "('duplicates_blocked', 1) "
                                "ON CONFLICT(key) DO UPDATE SET value = value + 1"
                            )
                        )
                        await cnt_session.commit()

    except Exception as e:
        logger.exception(f"Error in run_matching for comment {comment_id}: {e}")


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------

@app.get("/health")
async def health():
    return {"status": "healthy"}


@app.post("/webhook")
async def webhook(request: Request):
    """
    Receives webhook events from the mock API.

    Signature verification: HMAC-SHA256 over raw bytes using the registrant
    email as secret. Header: X-PseudoGram-Signature: sha256=<hex>.

    Returns 200 immediately after writing to processed_events (or confirming
    duplicate). Matching/sending is done asynchronously.

    DEDUP: The processed_events table has a PRIMARY KEY on event_id. If two
    deliveries of the same event arrive within milliseconds, the second INSERT
    raises IntegrityError and we return 200+duplicate — the DB constraint, NOT
    application logic, is what makes this race-safe.
    """
    # --- 1. Signature verification (over raw bytes, before JSON parse) ---
    sig_header = request.headers.get("X-PseudoGram-Signature", "")
    if not sig_header:
        raise HTTPException(status_code=401, detail="Missing X-PseudoGram-Signature")

    if sig_header.startswith("sha256="):
        sig_header = sig_header[len("sha256="):]

    raw_body = await request.body()
    expected = hmac.new(
        SIGNATURE_SECRET.encode("utf-8"), raw_body, hashlib.sha256
    ).hexdigest()

    if not hmac.compare_digest(expected, sig_header):
        logger.warning(f"Signature mismatch — rejecting webhook.")
        raise HTTPException(status_code=401, detail="Invalid signature")

    # --- 2. Parse JSON ---
    try:
        payload: Dict[str, Any] = json.loads(raw_body)
    except json.JSONDecodeError:
        raise HTTPException(status_code=400, detail="Invalid JSON")

    event_id = payload.get("event_id")
    event_type = payload.get("event_type")

    if not event_id or not event_type:
        raise HTTPException(status_code=400, detail="Missing event_id or event_type")

    # --- 3. Dedup via processed_events unique constraint ---
    async with async_session() as session:
        try:
            async with session.begin():
                session.add(ProcessedEvent(event_id=event_id, event_type=event_type))
        except IntegrityError:
            logger.info(f"Duplicate event {event_id} — returning 200 without reprocessing.")
            return {"status": "ok", "detail": "duplicate"}

    # --- 4. Route by event_type ---
    if event_type == "comment.deleted":
        await _handle_comment_deleted(payload)
    elif event_type == "comment.created":
        await _handle_comment_created(payload)
    else:
        logger.info(f"Ignoring unknown event_type={event_type}")

    return {"status": "ok"}


async def _handle_comment_deleted(payload: dict) -> None:
    """
    Marks comment as deleted and cancels any unsent DMs for it.

    CANCELLATION RULE (per spec):
      - If dm_sends row exists in status 'pending' → cancel (no API call made yet)
      - If dm_sends row exists in status 'queued' AND dm_id IS NULL → cancel
        (we set status='queued' as a soft-lock before the HTTP call, but dm_id
         not yet written means the call hasn't returned 200/202 yet)
      - If status='queued' AND dm_id IS NOT NULL → the mock API already accepted
        it; we leave it to reconciliation. We can't unsend.
      - If status='delivered' → leave it (can't unsend per spec).

    OUT-OF-ORDER: If comment.deleted arrives BEFORE comment.created, we upsert
    the comment row with deleted_at set. When comment.created arrives later,
    the upsert preserves deleted_at and run_matching() skips it.
    """
    data = payload.get("data") or {}
    comment_id = data.get("comment_id") or data.get("id") or payload.get("comment_id")

    if not comment_id:
        logger.error(f"comment.deleted: missing comment_id in {payload}")
        return

    now = datetime.datetime.utcnow()
    async with async_session() as session:
        # Upsert comment row with deleted_at (handles out-of-order arrival)
        stmt = sqlite_insert(Comment).values(
            comment_id=comment_id,
            post_id="",
            user_id="",
            username="",
            text="",
            created_at=now,
            deleted_at=now,
        )
        stmt = stmt.on_conflict_do_update(
            index_elements=[Comment.comment_id],
            set_={"deleted_at": now},
        )
        await session.execute(stmt)

        # Cancel pending DMs (never called the API yet)
        await session.execute(
            update(DMSend)
            .where(
                DMSend.comment_id == comment_id,
                DMSend.status == "pending",
            )
            .values(status="failed", updated_at=now)
        )

        # Cancel queued DMs where dm_id is NULL (soft-locked but not yet sent)
        await session.execute(
            update(DMSend)
            .where(
                DMSend.comment_id == comment_id,
                DMSend.status == "queued",
                DMSend.dm_id.is_(None),
            )
            .values(status="failed", updated_at=now)
        )

        await session.commit()

    logger.info(f"Processed comment.deleted for {comment_id}")


async def _handle_comment_created(payload: dict) -> None:
    """
    Upserts comment and hands off to matcher.

    UPSERT STRATEGY: ON CONFLICT(comment_id) updates text/post_id/user_id/username
    but deliberately DOES NOT overwrite deleted_at. This preserves the deleted
    marker if comment.deleted arrived first (out-of-order).
    """
    data = payload.get("data") or {}
    comment_id = data.get("comment_id") or data.get("id")
    post_id = data.get("post_id", "")
    from_data = data.get("from") or {}
    user_id = data.get("user_id") or from_data.get("user_id")
    username = data.get("username") or from_data.get("username", "")
    text_content = data.get("text") or data.get("content") or data.get("message")

    if not comment_id or not user_id or not text_content:
        logger.error(f"comment.created: missing fields. payload={payload}")
        return

    # Parse timestamp
    created_at = datetime.datetime.utcnow()
    created_at_val = data.get("created_at") or data.get("timestamp") or payload.get("sent_at")
    if created_at_val:
        try:
            created_at = datetime.datetime.fromisoformat(
                str(created_at_val).replace("Z", "+00:00")
            ).replace(tzinfo=None)
        except Exception:
            pass

    async with async_session() as session:
        # Upsert comment — do NOT overwrite deleted_at on conflict
        stmt = sqlite_insert(Comment).values(
            comment_id=comment_id,
            post_id=post_id,
            user_id=user_id,
            username=username,
            text=text_content,
            created_at=created_at,
            deleted_at=None,
        )
        stmt = stmt.on_conflict_do_update(
            index_elements=[Comment.comment_id],
            set_={
                "post_id": stmt.excluded.post_id,
                "user_id": stmt.excluded.user_id,
                "username": stmt.excluded.username,
                "text": stmt.excluded.text,
                "created_at": stmt.excluded.created_at,
                # deleted_at intentionally NOT updated — preserves out-of-order delete
            },
        )
        await session.execute(stmt)
        await session.commit()

    # Hand off to matcher asynchronously — webhook already returned 200
    asyncio.create_task(run_matching(comment_id))


# ---------------------------------------------------------------------------
# Rules
# ---------------------------------------------------------------------------

class RuleCreate(BaseModel):
    keyword: str
    dm_message: str


@app.post("/rules", status_code=201)
async def create_rule(rule_in: RuleCreate):
    if not rule_in.keyword.strip() or not rule_in.dm_message.strip():
        raise HTTPException(status_code=400, detail="keyword and dm_message must be non-empty")

    async with async_session() as session:
        rule = Rule(keyword=rule_in.keyword.strip(), dm_message=rule_in.dm_message.strip())
        session.add(rule)
        await session.commit()
        return {
            "rule_id": rule.rule_id,
            "keyword": rule.keyword,
            "dm_message": rule.dm_message,
        }


# ---------------------------------------------------------------------------
# Stats
# ---------------------------------------------------------------------------

@app.get("/stats")
async def get_stats():
    """
    Live stats derived from dm_sends table — no cached counters that can drift.

    STATS LAG NOTE: The 'queued' count includes DMs already accepted by the mock
    API (status='queued', dm_id set) but not yet confirmed as 'delivered' by the
    reconciliation loop. These lag reality by up to the reconciliation poll
    interval (~3s). This is documented and expected — not hidden.

    duplicates_blocked: Count of UNIQUE(rule_id, user_id) constraint collisions
    on dm_sends, tracked atomically in stats_counters. Does NOT include rejected
    processed_events (those are a separate dedup level).
    """
    async with async_session() as session:
        sent = (
            await session.execute(
                select(func.count(DMSend.id)).where(DMSend.status == "delivered")
            )
        ).scalar() or 0

        failed = (
            await session.execute(
                select(func.count(DMSend.id)).where(DMSend.status == "failed")
            )
        ).scalar() or 0

        queued = (
            await session.execute(
                select(func.count(DMSend.id)).where(
                    DMSend.status.in_(["pending", "queued"])
                )
            )
        ).scalar() or 0

        duplicates_blocked = (
            await session.execute(
                select(StatsCounter.value).where(
                    StatsCounter.key == "duplicates_blocked"
                )
            )
        ).scalar() or 0

    return {
        "sent": sent,
        "failed": failed,
        "queued": queued,
        "duplicates_blocked": duplicates_blocked,
    }
