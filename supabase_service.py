"""
supabase_service.py — Isolated persistence service for The Morning Ledger.
Handles daily snapshots and automatic 365-day rolling data cleanup.
"""

import os
import logging
from datetime import datetime, timezone
import requests

logger = logging.getLogger(__name__)

SUPABASE_URL = os.environ.get("SUPABASE_URL", "").strip().rstrip("/")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY", "").strip() or os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "").strip()


def is_configured() -> bool:
    return bool(SUPABASE_URL and SUPABASE_KEY)


def upsert_daily_snapshots(records: list) -> dict:
    """
    Upserts daily stock snapshots into Supabase via REST PostgREST endpoint.
    Uses 'resolution=merge-duplicates' based on primary key (ticker, snapshot_date).
    """
    if not is_configured():
        logger.info("Supabase not configured. Skipping snapshot persistence.")
        return {"status": "skipped", "reason": "not_configured"}

    if not records:
        return {"status": "skipped", "reason": "empty_payload"}

    url = f"{SUPABASE_URL}/rest/v1/daily_stock_snapshots"
    headers = {
        "apikey": SUPABASE_KEY,
        "Authorization": f"Bearer {SUPABASE_KEY}",
        "Content-Type": "application/json",
        "Prefer": "resolution=merge-duplicates"
    }

    try:
        resp = requests.post(url, headers=headers, json=records, timeout=15)
        if resp.status_code in (200, 201):
            logger.info("Successfully persisted %d stock snapshots to Supabase", len(records))
            # Run background pruner to keep database size under control (1-year rolling retention)
            prune_stale_snapshots()
            return {"status": "success", "count": len(records)}
        else:
            logger.warning("Supabase upsert failed HTTP %d: %s", resp.status_code, resp.text[:200])
            return {"status": "error", "code": resp.status_code, "error": resp.text[:200]}
    except Exception as e:
        logger.error("Exception during Supabase upsert: %s", str(e))
        return {"status": "error", "error": str(e)}


def prune_stale_snapshots():
    """
    Silently deletes records older than 365 days to respect free tier boundaries.
    """
    if not is_configured():
        return
    try:
        from datetime import timedelta
        cutoff_date = (datetime.now(timezone.utc) - timedelta(days=365)).strftime("%Y-%m-%d")
        url = f"{SUPABASE_URL}/rest/v1/daily_stock_snapshots?snapshot_date=lt.{cutoff_date}"
        headers = {
            "apikey": SUPABASE_KEY,
            "Authorization": f"Bearer {SUPABASE_KEY}"
        }
        requests.delete(url, headers=headers, timeout=10)
    except Exception as e:
        logger.debug("Stale snapshot prune skipped: %s", e)


def get_stock_history(ticker: str, limit: int = 90) -> list:
    """
    Retrieves time-series history for a stock to compute mean-reversion & trend metrics.
    """
    if not is_configured():
        return []

    clean_ticker = ticker.strip().upper()
    url = f"{SUPABASE_URL}/rest/v1/daily_stock_snapshots?ticker=eq.{clean_ticker}&order=snapshot_date.desc&limit={limit}"
    headers = {
        "apikey": SUPABASE_KEY,
        "Authorization": f"Bearer {SUPABASE_KEY}"
    }

    try:
        resp = requests.get(url, headers=headers, timeout=10)
        if resp.status_code == 200:
            return resp.json()
        return []
    except Exception as e:
        logger.error("Error fetching history for %s: %s", clean_ticker, e)
        return []