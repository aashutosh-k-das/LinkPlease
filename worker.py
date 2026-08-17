import asyncio
import datetime
import logging
import time
import os
import httpx
from sqlalchemy import select, update, and_, or_
from database import async_session
from models import DMSend, Rule
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("linkplease.worker")

API_KEY = os.getenv(
    "PSEUDOGRAM_API_KEY",
    "YWFzaHV0b3Noa3VtYXJfZGFzQHNybWFwLmVkdS5pbg.ca35bded3f3bd6490a61",
)
BASE_URL = "https://pseudogram-api.onrender.com"

# BEHAVIOUR NOTE: The mock API returns HTTP 200 (not 202) on successful DM acceptance.
# The spec says 202, but observed real behaviour is 200. We accept both.
ACCEPTED_CODES = {200, 202}

# Max retry attempts before marking as failed
MAX_ATTEMPTS = 5


class TokenBucket:
    """
    Token bucket rate limiter for 10 req / 60s.
    
    LIMITATION: The lock is released during sleep so other coroutines can proceed.
    However, since the worker is single-threaded (one loop), this is mostly
    for safety in future multi-worker scenarios.
    
    KNOWN EDGE CASE: If the process crashes while the worker is sleeping inside
    acquire(), the sleep time is lost but no data is lost — the DB row's
    next_retry_at was already set, so on restart the row will be retried
    correctly after next_retry_at expires.
    """

    def __init__(self, max_tokens: int, refill_rate: float):
        self.max_tokens = max_tokens
        self.refill_rate = refill_rate  # tokens per second
        self.tokens = float(max_tokens)
        self.last_refill = time.monotonic()
        self.lock = asyncio.Lock()

    async def acquire(self):
        while True:
            async with self.lock:
                now = time.monotonic()
                elapsed = now - self.last_refill
                self.last_refill = now
                self.tokens = min(float(self.max_tokens), self.tokens + elapsed * self.refill_rate)

                if self.tokens >= 1.0:
                    self.tokens -= 1.0
                    return  # token granted

                # Calculate sleep needed, then release lock BEFORE sleeping
                sleep_time = (1.0 - self.tokens) / self.refill_rate

            # Lock is released here — sleep without holding it
            logger.info(f"Token bucket empty. Sleeping {sleep_time:.2f}s for rate limit.")
            await asyncio.sleep(sleep_time)


# Single process-wide limiter: 10 req / 60s
rate_limiter = TokenBucket(max_tokens=10, refill_rate=10.0 / 60.0)


async def worker_loop():
    """
    Continuously picks up dm_sends rows in status 'pending' or 'queued' (with
    next_retry_at <= now and no dm_id yet) and attempts to send them via the
    mock API.

    DURABILITY: All state lives in dm_sends. If the process crashes mid-send:
    - The HTTP request may have already left the network stack and reached the
      mock API. On restart, we'll retry with the same Idempotency-Key, so the
      mock API will deduplicate and return the same dm_id — no double-send.
    - We set next_retry_at = now+30s as a soft lock before sending. If we crash,
      this lock expires after 30s and the row becomes eligible again.

    LIMITATION: The 30s lock is not a hard lock. Under concurrent workers
    (e.g. multiple Render replicas), two workers could both pick the same row.
    The Idempotency-Key header saves us from double-sending, but both workers
    will write the response — last writer wins. This is safe for status updates.
    """
    logger.info("Worker loop started.")
    transport = httpx.AsyncHTTPTransport(verify=False)

    async with httpx.AsyncClient(transport=transport, timeout=30.0) as client:
        while True:
            try:
                now = datetime.datetime.utcnow()
                async with async_session() as session:
                    # Pick next eligible row:
                    # - status='pending' (never attempted yet, no dm_id)
                    # - OR status='queued' + dm_id IS NULL + next_retry_at <= now
                    #   (queued means we set it to queued after a 500; dm_id=None
                    #    means we never got a successful acceptance yet)
                    stmt = (
                        select(DMSend, Rule.dm_message)
                        .join(Rule, DMSend.rule_id == Rule.rule_id)
                        .where(
                            and_(
                                DMSend.dm_id.is_(None),
                                or_(
                                    DMSend.status == "pending",
                                    and_(
                                        DMSend.status == "queued",
                                        DMSend.next_retry_at <= now,
                                    ),
                                ),
                            )
                        )
                        .order_by(DMSend.created_at.asc())
                        .limit(1)
                    )
                    res = await session.execute(stmt)
                    row = res.first()

                    if not row:
                        await asyncio.sleep(0.5)
                        continue

                    dm_send, dm_message = row
                    dm_send_id = dm_send.id
                    user_id = dm_send.user_id
                    comment_id = dm_send.comment_id
                    idempotency_key = dm_send.idempotency_key
                    attempt_count = dm_send.attempt_count

                    # Soft-lock: push next_retry_at far out so we don't pick this
                    # row again while we're in-flight. Reset to 'queued' so reconciler
                    # ignores it (it has no dm_id yet).
                    dm_send.status = "queued"
                    dm_send.next_retry_at = now + datetime.timedelta(seconds=60)
                    await session.commit()

                # Rate-limit BEFORE the HTTP call
                await rate_limiter.acquire()

                headers = {
                    "x-api-key": API_KEY,
                    "Idempotency-Key": idempotency_key,
                    "Content-Type": "application/json",
                }
                payload = {
                    "recipient_user_id": user_id,
                    "message": dm_message,
                    "comment_id": comment_id,
                }

                logger.info(f"Sending DM {dm_send_id} to {user_id} (attempt {attempt_count + 1})")

                try:
                    response = await client.post(
                        f"{BASE_URL}/v1/dm/send",
                        json=payload,
                        headers=headers,
                    )
                except httpx.RequestError as exc:
                    # Network failure — treat like 500, retry with backoff
                    logger.error(f"Network error for DM {dm_send_id}: {exc}")
                    async with async_session() as session:
                        res = await session.execute(
                            select(DMSend).where(DMSend.id == dm_send_id)
                        )
                        db_row = res.scalar_one_or_none()
                        if db_row:
                            db_row.attempt_count += 1
                            if db_row.attempt_count >= MAX_ATTEMPTS:
                                db_row.status = "failed"
                                logger.error(f"DM {dm_send_id} exhausted retries after network errors.")
                            else:
                                backoff = min(60, 2 ** db_row.attempt_count)
                                db_row.next_retry_at = (
                                    datetime.datetime.utcnow()
                                    + datetime.timedelta(seconds=backoff)
                                )
                            db_row.updated_at = datetime.datetime.utcnow()
                            await session.commit()
                    continue

                status_code = response.status_code
                logger.info(f"DM {dm_send_id} → HTTP {status_code}")

                async with async_session() as session:
                    res = await session.execute(
                        select(DMSend).where(DMSend.id == dm_send_id)
                    )
                    db_row = res.scalar_one_or_none()
                    if not db_row:
                        logger.warning(f"DM {dm_send_id} disappeared from DB — skipping.")
                        continue

                    if status_code in ACCEPTED_CODES:
                        # 200 or 202: mock API accepted the send request.
                        # NOTE: Spec says 202, but mock API returns 200. Both handled.
                        res_data = response.json()
                        dm_id = res_data.get("dm_id") or res_data.get("id")
                        db_row.dm_id = dm_id
                        db_row.status = "queued"  # reconciliation loop will update to delivered/failed
                        db_row.updated_at = datetime.datetime.utcnow()
                        logger.info(f"DM {dm_send_id} accepted, dm_id={dm_id}")

                    elif status_code == 429:
                        # Rate limited — DON'T count as attempt
                        retry_after = int(response.headers.get("Retry-After", 10))
                        db_row.next_retry_at = (
                            datetime.datetime.utcnow()
                            + datetime.timedelta(seconds=retry_after)
                        )
                        db_row.updated_at = datetime.datetime.utcnow()
                        logger.warning(
                            f"DM {dm_send_id} rate limited. Sleeping {retry_after}s."
                        )
                        await session.commit()
                        # Sleep the whole worker to flush the window
                        await asyncio.sleep(retry_after)
                        continue

                    elif status_code == 400:
                        # Bad request — don't retry
                        db_row.status = "failed"
                        db_row.updated_at = datetime.datetime.utcnow()
                        logger.error(
                            f"DM {dm_send_id} failed with 400 (bad payload): {response.text}"
                        )

                    elif 500 <= status_code < 600:
                        # Server error — retry with exponential backoff
                        db_row.attempt_count += 1
                        db_row.updated_at = datetime.datetime.utcnow()
                        if db_row.attempt_count >= MAX_ATTEMPTS:
                            db_row.status = "failed"
                            logger.error(
                                f"DM {dm_send_id} failed after {MAX_ATTEMPTS} attempts."
                            )
                        else:
                            backoff = min(60, 2 ** db_row.attempt_count)
                            db_row.next_retry_at = (
                                datetime.datetime.utcnow()
                                + datetime.timedelta(seconds=backoff)
                            )
                            logger.warning(
                                f"DM {dm_send_id} got {status_code}; backoff {backoff}s "
                                f"(attempt {db_row.attempt_count}/{MAX_ATTEMPTS})"
                            )

                    else:
                        db_row.status = "failed"
                        db_row.updated_at = datetime.datetime.utcnow()
                        logger.error(
                            f"DM {dm_send_id} unexpected HTTP {status_code}: {response.text}"
                        )

                    await session.commit()

            except Exception as e:
                logger.exception(f"Unhandled error in worker loop: {e}")
                await asyncio.sleep(1)


async def reconciliation_loop():
    """
    Polls GET /v1/dm/{dm_id} for every dm_sends row in status='queued' with a
    non-null dm_id. Updates local status to 'delivered' or 'failed' once the
    mock API finalises the DM.

    PURPOSE: Catches "202/200 accepted but later failed" — Part C requirement.

    STATS LAG: /stats numbers for queued→delivered/failed transitions lag reality
    by up to the reconciliation poll interval (currently 3 seconds). This is
    documented and expected — the stats endpoint says so.

    BEHAVIOUR: GET /v1/dm/{dm_id} reads are free (no rate limit per spec).
    """
    logger.info("Reconciliation loop started.")
    transport = httpx.AsyncHTTPTransport(verify=False)

    async with httpx.AsyncClient(transport=transport, timeout=15.0) as client:
        while True:
            try:
                async with async_session() as session:
                    stmt = select(DMSend).where(
                        and_(
                            DMSend.status == "queued",
                            DMSend.dm_id.isnot(None),
                        )
                    )
                    res = await session.execute(stmt)
                    rows = res.scalars().all()

                for row in rows:
                    dm_send_id = row.id
                    dm_id = row.dm_id

                    try:
                        response = await client.get(
                            f"{BASE_URL}/v1/dm/{dm_id}",
                            headers={"x-api-key": API_KEY},
                        )
                    except httpx.RequestError as exc:
                        logger.error(f"Reconciliation poll failed for DM {dm_send_id}: {exc}")
                        continue

                    if response.status_code == 200:
                        api_status = response.json().get("status")
                        logger.info(
                            f"Reconciliation DM {dm_send_id} (dm_id={dm_id}): {api_status}"
                        )
                        if api_status in ("delivered", "failed"):
                            async with async_session() as session:
                                res = await session.execute(
                                    select(DMSend).where(DMSend.id == dm_send_id)
                                )
                                db_row = res.scalar_one_or_none()
                                if db_row and db_row.status == "queued":
                                    db_row.status = api_status
                                    db_row.updated_at = datetime.datetime.utcnow()
                                    await session.commit()
                    elif response.status_code == 404:
                        logger.warning(f"Reconciliation: dm_id {dm_id} not found (404). Leaving as queued.")
                    else:
                        logger.error(
                            f"Reconciliation: unexpected {response.status_code} for dm_id {dm_id}"
                        )

                await asyncio.sleep(3)

            except Exception as e:
                logger.exception(f"Unhandled error in reconciliation loop: {e}")
                await asyncio.sleep(3)
