#!/usr/bin/env python3
"""
LinkPlease test script.

Applies for an API key (if not already done), registers keyword rules,
starts the 500-event simulation, waits for completion and queue drain,
then prints a diff between /stats and the truth endpoint.

Usage:
    python3 test_simulation.py [--webhook-url URL]
"""

import argparse
import hashlib
import hmac
import json
import os
import ssl
import sys
import time
import urllib.error
import urllib.request
from dotenv import load_dotenv

load_dotenv()

PSEUDOGRAM_BASE = "https://pseudogram-api.onrender.com"
LOCAL_BASE = "http://127.0.0.1:8000"
SECRET = os.getenv("PSEUDOGRAM_SIGNATURE_SECRET", "")
API_KEY = os.getenv("PSEUDOGRAM_API_KEY", "")
EMAIL = "aashutoshkumar_das@srmap.edu.in"
SSL_CTX = ssl._create_unverified_context()

# Keywords matching what the simulator actually sends (observed from probe runs)
RULES = [
    {"keyword": "price", "dm_message": "Hi! Here is our price list: https://example.com/prices"},
    {"keyword": "info",  "dm_message": "Hi! Here is the info you asked for."},
    {"keyword": "link",  "dm_message": "Here is the link: https://example.com/link"},
    {"keyword": "details", "dm_message": "Here are the details you requested!"},
    {"keyword": "Price", "dm_message": "Hi! Price list: https://example.com/prices"},  # case dup test — will be blocked by unique constraint
]


def pg_post(path: str, body: dict) -> dict:
    data = json.dumps(body).encode()
    req = urllib.request.Request(
        f"{PSEUDOGRAM_BASE}{path}", data=data,
        headers={"Content-Type": "application/json", "x-api-key": API_KEY},
        method="POST",
    )
    with urllib.request.urlopen(req, context=SSL_CTX) as r:
        return json.loads(r.read())


def pg_get(path: str) -> dict:
    req = urllib.request.Request(
        f"{PSEUDOGRAM_BASE}{path}",
        headers={"x-api-key": API_KEY},
    )
    with urllib.request.urlopen(req, context=SSL_CTX) as r:
        return json.loads(r.read())


def local_post(path: str, body: dict) -> dict:
    data = json.dumps(body).encode()
    req = urllib.request.Request(
        f"{LOCAL_BASE}{path}", data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req) as r:
        return json.loads(r.read())


def local_get(path: str) -> dict:
    with urllib.request.urlopen(f"{LOCAL_BASE}{path}") as r:
        return json.loads(r.read())


def step(msg: str):
    print(f"\n{'='*60}\n{msg}\n{'='*60}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--webhook-url",
        default="https://lpfrg0-ip-103-217-237-58.tunnelmole.net/webhook",
        help="Public URL of our /webhook endpoint",
    )
    parser.add_argument(
        "--events", type=int, default=500,
        help="Number of events to simulate",
    )
    parser.add_argument(
        "--duration", type=int, default=10,
        help="Simulation duration in seconds",
    )
    args = parser.parse_args()

    # 1. Apply for API key (idempotent)
    step("1. Applying for API key")
    try:
        r = pg_post("/v1/apply", {
            "name": "Aashutosh Kumar Das",
            "email": EMAIL,
            "phone": "+919876543210",
            "linkedin_url": "https://www.linkedin.com/in/aashutoshkumar-das/",
        })
        print(f"Apply response: {r}")
    except Exception as e:
        print(f"Apply (may already exist): {e}")

    # 2. Register rules
    step("2. Registering keyword rules")
    for rule in RULES:
        try:
            r = local_post("/rules", rule)
            print(f"  Created rule {r['rule_id']}: keyword='{r['keyword']}'")
        except urllib.error.HTTPError as e:
            print(f"  Rule '{rule['keyword']}' error: {e.read().decode()}")

    # 3. Start simulation
    step(f"3. Starting {args.events}-event simulation → {args.webhook_url}")
    run_data = pg_post("/v1/simulate/start", {
        "webhook_url": args.webhook_url,
        "count": args.events,
        "duration_seconds": args.duration,
    })
    run_id = run_data.get("run_id")
    print(f"  run_id={run_id}, status={run_data.get('status')}")
    if not run_id:
        print("ERROR: No run_id returned.")
        sys.exit(1)

    # 4. Poll truth until complete
    step("4. Waiting for simulator to complete...")
    truth = {}
    while True:
        truth = pg_get(f"/v1/simulate/{run_id}/truth")
        sim_status = truth.get("status")
        print(f"  Simulator status: {sim_status}")
        if sim_status == "complete":
            break
        time.sleep(5)

    print(f"\n  Truth: {json.dumps(truth, indent=4)}")

    # 5. Wait for local queue to drain (queued → 0)
    step("5. Waiting for local worker to drain queue...")
    stats = {}
    while True:
        stats = local_get("/stats")
        q = stats.get("queued", 0)
        print(
            f"  sent={stats['sent']}  failed={stats['failed']}  "
            f"queued={q}  blocked={stats['duplicates_blocked']}"
        )
        if q == 0:
            break
        time.sleep(10)

    # 6. Print diff
    step("6. FINAL COMPARISON")
    expected_recipients = truth.get("expected_unique_recipient_count", "?")
    webhook_200s = truth.get("webhook_200_count", "?")
    our_sent = stats.get("sent", 0)
    our_failed = stats.get("failed", 0)
    our_blocked = stats.get("duplicates_blocked", 0)

    print(f"  Simulator expected unique recipients : {expected_recipients}")
    print(f"  Simulator webhook 200 count          : {webhook_200s}")
    print(f"  Our  sent (delivered)                : {our_sent}")
    print(f"  Our  failed                          : {our_failed}")
    print(f"  Our  duplicates_blocked              : {our_blocked}")
    print(f"  Our  total DM sends attempted        : {our_sent + our_failed}")
    print()

    # Delta
    if isinstance(expected_recipients, int):
        delta = our_sent - expected_recipients
        sign = "+" if delta >= 0 else ""
        print(f"  DELTA (our_sent - expected_unique)   : {sign}{delta}")
        if delta == 0:
            print("  ✅ Perfect match!")
        elif delta > 0:
            print("  ⚠️  Over-delivered (possible duplicate sends)")
        else:
            print("  ⚠️  Under-delivered (some DMs failed or not yet delivered)")


if __name__ == "__main__":
    main()
