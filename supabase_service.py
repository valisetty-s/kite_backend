"""
supabase_service.py — Isolated persistence service for The Morning Ledger.
Handles daily snapshots, quarterly financial history, and rolling cleanup.
"""

import os
import logging
from datetime import datetime, timedelta, timezone
import requests

logger = logging.getLogger(__name__)

SUPABASE_URL = os.environ.get("SUPABASE_URL", "").strip().rstrip("/")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY", "").strip() or os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "").strip()
IST_TZ = timezone(timedelta(hours=5, minutes=30))


def is_configured() -> bool:
    return bool(SUPABASE_URL and SUPABASE_KEY)


def _now_ist_iso() -> str:
    return datetime.now(IST_TZ).isoformat()


def _now_ist_wall_str() -> str:
    return datetime.now(IST_TZ).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + " IST"



def _attach_ist_created_at(records: list) -> list:
    ts_ist = _now_ist_iso()
    out = []
    for r in records:
        if isinstance(r, dict):
            item = dict(r)
            if not item.get("created_at"):
                item["created_at"] = ts_ist
            out.append(item)
    return out


def upsert_daily_snapshots(records: list) -> dict:
    if not is_configured() or not records:
        return {"status": "skipped", "reason": "not_configured_or_empty"}

    url = f"{SUPABASE_URL}/rest/v1/daily_stock_snapshots?on_conflict=ticker,snapshot_date"
    headers = {
        "apikey": SUPABASE_KEY,
        "Authorization": f"Bearer {SUPABASE_KEY}",
        "Content-Type": "application/json",
        "Prefer": "resolution=merge-duplicates"
    }
    ts_ist = _now_ist_iso()
    prepared_records = []
    for r in records:
        if isinstance(r, dict):
            item = dict(r)
            item["created_at"] = ts_ist
            if item.get("garp_score") is not None and not item.get("last_garp_audit_time"):
                item["last_garp_audit_time"] = ts_ist
            prepared_records.append(item)
    try:
        resp = requests.post(url, headers=headers, json=prepared_records, timeout=15)
        if resp.status_code in (200, 201, 204):
            prune_stale_snapshots()
            return {"status": "success", "count": len(records)}
        return {"status": "error", "code": resp.status_code, "error": resp.text[:200]}
    except Exception as e:
        logger.error("Exception during daily snapshots upsert: %s", str(e))
        return {"status": "error", "error": str(e)}


def _clamp_numeric_6_2(val):
    if val is None:
        return None
    try:
        num = float(val)
    except (ValueError, TypeError):
        return None
    if num != num or num == float("inf") or num == float("-inf"):
        return None
    if num > 9999.99:
        return 9999.99
    if num < -9999.99:
        return -9999.99
    return round(num, 2)


def _sanitize_quarterly_records(records: list) -> list:
    ts_ist = _now_ist_iso()
    out = []
    for r in records:
        if not isinstance(r, dict):
            continue
        item = dict(r)
        for col in ("revenue_growth_yoy", "pat_growth_yoy", "opm_pct", "roce_pct"):
            if col in item:
                item[col] = _clamp_numeric_6_2(item[col])
        item["created_at"] = ts_ist
        out.append(item)
    return out


def upsert_quarterly_fundamentals(records: list) -> dict:
    """
    Upserts quarterly financials and growth history by Indian FY quarter (e.g. FY27-Q2).
    Uses on_conflict=ticker,quarter_period to update existing quarter numbers cleanly.
    """
    if not is_configured() or not records:
        return {"status": "skipped", "reason": "not_configured_or_empty"}

    records = _sanitize_quarterly_records(records)
    if not records:
        return {"status": "skipped", "reason": "empty_payload"}
    url = f"{SUPABASE_URL}/rest/v1/quarterly_fundamentals?on_conflict=ticker,quarter_period"
    headers = {
        "apikey": SUPABASE_KEY,
        "Authorization": f"Bearer {SUPABASE_KEY}",
        "Content-Type": "application/json",
        "Prefer": "resolution=merge-duplicates"
    }
    try:
        resp = requests.post(url, headers=headers, json=records, timeout=15)
        if resp.status_code in (200, 201, 204):
            logger.info("Successfully persisted %d quarterly fundamental records to Supabase", len(records))
            return {"status": "success", "count": len(records)}
        return {"status": "error", "code": resp.status_code, "error": resp.text[:200]}
    except Exception as e:
        logger.error("Exception during quarterly fundamentals upsert: %s", str(e))
        return {"status": "error", "error": str(e)}


def prune_stale_snapshots():
    if not is_configured():
        return
    try:
        cutoff_date = (datetime.now(IST_TZ) - timedelta(days=365)).strftime("%Y-%m-%d")
        url = f"{SUPABASE_URL}/rest/v1/daily_stock_snapshots?snapshot_date=lt.{cutoff_date}"
        headers = {"apikey": SUPABASE_KEY, "Authorization": f"Bearer {SUPABASE_KEY}"}
        requests.delete(url, headers=headers, timeout=10)
    except Exception as e:
        logger.debug("Stale snapshot prune skipped: %s", e)


def get_stock_history(ticker: str, limit: int = 90) -> list:
    if not is_configured():
        return []
    clean_ticker = ticker.strip().upper()
    url = f"{SUPABASE_URL}/rest/v1/daily_stock_snapshots?ticker=eq.{clean_ticker}&order=snapshot_date.desc&limit={limit}"
    headers = {"apikey": SUPABASE_KEY, "Authorization": f"Bearer {SUPABASE_KEY}"}
    try:
        resp = requests.get(url, headers=headers, timeout=10)
        return resp.json() if resp.status_code == 200 else []
    except Exception:
        return []


def get_quarterly_history(ticker: str) -> list:
    if not is_configured():
        return []
    clean_ticker = ticker.strip().upper()
    url = f"{SUPABASE_URL}/rest/v1/quarterly_fundamentals?ticker=eq.{clean_ticker}&order=quarter_period.desc"
    headers = {"apikey": SUPABASE_KEY, "Authorization": f"Bearer {SUPABASE_KEY}"}
    try:
        resp = requests.get(url, headers=headers, timeout=10)
        return resp.json() if resp.status_code == 200 else []
    except Exception:
        return []



def get_all_recent_snapshots(limit: int = 1200) -> list:
    if not is_configured():
        return []
    url = f"{SUPABASE_URL}/rest/v1/daily_stock_snapshots?order=snapshot_date.desc&limit={limit}"
    headers = {"apikey": SUPABASE_KEY, "Authorization": f"Bearer {SUPABASE_KEY}"}
    try:
        resp = requests.get(url, headers=headers, timeout=15)
        return resp.json() if resp.status_code == 200 else []
    except Exception:
        return []


def get_all_quarterly_fundamentals(limit: int = 2000) -> list:
    if not is_configured():
        return []
    url = f"{SUPABASE_URL}/rest/v1/quarterly_fundamentals?order=quarter_period.desc&limit={limit}"
    headers = {"apikey": SUPABASE_KEY, "Authorization": f"Bearer {SUPABASE_KEY}"}
    try:
        resp = requests.get(url, headers=headers, timeout=15)
        return resp.json() if resp.status_code == 200 else []
    except Exception:
        return []
