"""
supabase_service.py — Isolated persistence service for The Morning Ledger.
Handles daily snapshots, quarterly financial history, non-destructive merges,
and rolling cleanup.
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


def _normalize_ist_seconds(ts_val=None) -> str:
    if not ts_val:
        return datetime.now(IST_TZ).replace(microsecond=0).isoformat()
    if isinstance(ts_val, datetime):
        dt = ts_val.astimezone(IST_TZ) if ts_val.tzinfo else ts_val.replace(tzinfo=IST_TZ)
        return dt.replace(microsecond=0).isoformat()
    s = str(ts_val).strip()
    if not s:
        return datetime.now(IST_TZ).replace(microsecond=0).isoformat()
    try:
        iso_s = s.replace("Z", "+00:00")
        dt = datetime.fromisoformat(iso_s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=IST_TZ)
        else:
            dt = dt.astimezone(IST_TZ)
        return dt.replace(microsecond=0).isoformat()
    except Exception:
        # Fallback: strip fractional seconds and normalize offset if present
        s_clean = re.sub(r"\.\d+", "", s)
        return s_clean


def _now_ist_iso() -> str:
    return _normalize_ist_seconds()


def _now_ist_wall_str() -> str:
    return datetime.now(IST_TZ).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + " IST"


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


def _get_headers() -> dict:
    return {
        "apikey": SUPABASE_KEY,
        "Authorization": f"Bearer {SUPABASE_KEY}",
        "Content-Type": "application/json",
        "Prefer": "resolution=merge-duplicates"
    }


def upsert_daily_snapshots(records: list) -> dict:
    """
    Non-destructive upsert of daily snapshots into Supabase.
    Fetches existing rows for today first; if incoming record has None for any
    column that already has data in the database, the existing value is preserved!
    """
    if not is_configured() or not records:
        return {"status": "skipped", "reason": "not_configured_or_empty"}

    headers = _get_headers()
    ts_ist = _now_ist_iso()

    dates = list({r.get("snapshot_date") for r in records if isinstance(r, dict) and r.get("snapshot_date")})

    existing_rows_map = {}
    if dates:
        try:
            date_filter = f"in.({','.join(dates)})"
            query_url = f"{SUPABASE_URL}/rest/v1/daily_stock_snapshots?snapshot_date={date_filter}&limit=1000"
            get_resp = requests.get(query_url, headers=headers, timeout=10)
            if get_resp.status_code == 200:
                for row in get_resp.json():
                    row.pop("last_garp_audit_time", None)
                    key = (str(row.get("ticker", "")).upper(), str(row.get("snapshot_date", "")))
                    existing_rows_map[key] = row
        except Exception as e:
            logger.warning("Could not pre-fetch existing snapshots for non-destructive merge: %s", e)

    prepared_records = []
    for r in records:
        if not isinstance(r, dict):
            continue
        ticker = str(r.get("ticker", "")).upper()
        snap_date = str(r.get("snapshot_date", ""))
        existing = existing_rows_map.get((ticker, snap_date), {})

        item = dict(existing)
        for k, v in r.items():
            if v is not None or k not in item:
                item[k] = v
        if "missing_fundamentals" in r and isinstance(r["missing_fundamentals"], bool):
            item["missing_fundamentals"] = r["missing_fundamentals"]

        item["created_at"] = _normalize_ist_seconds(item.get("created_at") or ts_ist)

        # Keep audit timestamp in a side map without sending `_audit_ts` or `last_garp_audit_time` to daily_stock_snapshots
        audit_ts = r.get("last_garp_audit_time") or item.get("last_garp_audit_time") or ts_ist
        item.pop("_audit_ts", None)
        item.pop("last_garp_audit_time", None)

        prepared_records.append(item)
        if item.get("ticker"):
            has_explicit_flag = "missing_fundamentals" in item and isinstance(item["missing_fundamentals"], bool)
            has_score = item.get("garp_score") is not None
            if has_explicit_flag or has_score:
                existing_rows_map[(ticker, snap_date + "::audit_ts")] = {
                    "ticker": item["ticker"],
                    "missing_fundamentals": bool(item["missing_fundamentals"]) if has_explicit_flag else (not has_score),
                    "garp_score": item.get("garp_score"),
                    "last_garp_audit_time": audit_ts,
                }

    url = f"{SUPABASE_URL}/rest/v1/daily_stock_snapshots?on_conflict=ticker,snapshot_date"
    try:
        resp = requests.post(url, headers=headers, json=prepared_records, timeout=15)
        if resp.status_code in (200, 201, 204):
            meta_updates = [
                v for (k_t, k_d), v in existing_rows_map.items()
                if str(k_d).endswith("::audit_ts")
            ]
            cleaned_snap_rows = [
                {k: v for k, v in item.items() if k not in ("last_garp_audit_time", "_audit_ts")}
                for item in prepared_records
            ]
            meta_res = upsert_stock_audit_metadata(meta_updates) if meta_updates else {"status": "skipped", "count": 0}
            prune_stale_snapshots()
            return {"status": "success", "count": len(cleaned_snap_rows), "audit_metadata": meta_res}
        return {"status": "error", "code": resp.status_code, "error": resp.text[:200]}
    except Exception as e:
        logger.error("Exception during daily snapshots upsert: %s", str(e))
        return {"status": "error", "error": str(e)}


def upsert_quarterly_fundamentals(records: list) -> dict:
    """
    Non-destructive upsert of quarterly fundamentals.
    Clamps numeric(6,2) values to [-9999.99, 9999.99] and preserves existing values
    so failed lookups never overwrite previously established quarterly metrics.
    """
    if not is_configured() or not records:
        return {"status": "skipped", "reason": "not_configured_or_empty"}

    headers = _get_headers()
    ts_ist = _now_ist_iso()

    tickers = list({str(r.get("ticker", "")).upper() for r in records if isinstance(r, dict) and r.get("ticker")})
    existing_q_map = {}
    if tickers:
        try:
            for i in range(0, len(tickers), 50):
                batch_t = tickers[i:i+50]
                q_url = f"{SUPABASE_URL}/rest/v1/quarterly_fundamentals?ticker=in.({','.join(batch_t)})&limit=1500"
                get_q = requests.get(q_url, headers=headers, timeout=10)
                if get_q.status_code == 200:
                    for row in get_q.json():
                        key = (str(row.get("ticker", "")).upper(), str(row.get("quarter_period", "")).upper())
                        existing_q_map[key] = row
        except Exception as e:
            logger.warning("Could not pre-fetch existing quarterly fundamentals: %s", e)

    prepared_q = []
    for r in records:
        if not isinstance(r, dict):
            continue
        ticker = str(r.get("ticker", "")).upper()
        q_period = str(r.get("quarter_period", "")).upper()
        existing = existing_q_map.get((ticker, q_period), {})

        item = dict(existing)
        for k, v in r.items():
            if v is not None or k not in item:
                item[k] = v

        for col in ("revenue_growth_yoy", "pat_growth_yoy", "opm_pct", "roce_pct"):
            if col in item:
                item[col] = _clamp_numeric_6_2(item[col])

        item["created_at"] = _normalize_ist_seconds(item.get("created_at") or ts_ist)

        prepared_q.append(item)

    url = f"{SUPABASE_URL}/rest/v1/quarterly_fundamentals?on_conflict=ticker,quarter_period"
    try:
        resp = requests.post(url, headers=headers, json=prepared_q, timeout=15)
        if resp.status_code in (200, 201, 204):
            logger.info("Successfully persisted %d quarterly fundamental records to Supabase", len(prepared_q))
            return {"status": "success", "count": len(prepared_q)}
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


def upsert_stock_audit_metadata(updates: list) -> dict:
    """
    Upserts mutable per-stock audit orchestration state into `stock_audit_metadata`
    (1 row per ticker: missing_fundamentals, last_garp_audit_time, latest_garp_score,
    last_fund_fetch_attempt, last_fund_fetch_status, consecutive_fetch_failures).
    """
    if not is_configured() or not updates:
        return {"status": "skipped", "count": 0}

    headers = _get_headers()
    ts_ist = _now_ist_iso()

    tickers = list({
        str(u.get("ticker", "")).strip().upper()
        for u in updates
        if isinstance(u, dict) and str(u.get("ticker", "")).strip()
    })
    if not tickers:
        return {"status": "skipped", "count": 0}

    existing_map = {}
    try:
        for i in range(0, len(tickers), 50):
            batch_t = tickers[i:i + 50]
            q_url = f"{SUPABASE_URL}/rest/v1/stock_audit_metadata?ticker=in.({','.join(batch_t)})&limit=1000"
            get_resp = requests.get(q_url, headers=headers, timeout=10)
            if get_resp.status_code == 200:
                for row in get_resp.json():
                    t_key = str(row.get("ticker", "")).strip().upper()
                    if t_key:
                        existing_map[t_key] = row
    except Exception as e:
        logger.warning("Could not pre-fetch existing stock_audit_metadata rows: %s", e)

    merged_by_ticker = {}
    for u in updates:
        if not isinstance(u, dict):
            continue
        t = str(u.get("ticker", "")).strip().upper()
        if not t:
            continue

        base = dict(existing_map.get(t) or merged_by_ticker.get(t) or {"ticker": t})
        base["ticker"] = t

        if "missing_fundamentals" in u and u["missing_fundamentals"] is not None:
            missing_bool = bool(u["missing_fundamentals"])
        elif u.get("garp_score") is not None:
            missing_bool = False
        else:
            missing_bool = bool(base.get("missing_fundamentals", False))

        base["missing_fundamentals"] = missing_bool
        base["last_fund_fetch_attempt"] = _normalize_ist_seconds(u.get("last_fund_fetch_attempt") or ts_ist)
        base["last_fund_fetch_status"] = u.get("last_fund_fetch_status") or ("MISSING_FUNDAMENTALS" if missing_bool else "OK")

        if u.get("garp_score") is not None:
            try:
                base["latest_garp_score"] = _clamp_numeric_6_2(float(u["garp_score"]))
            except (ValueError, TypeError):
                pass
        elif "latest_garp_score" in u and u["latest_garp_score"] is not None:
            base["latest_garp_score"] = _clamp_numeric_6_2(u["latest_garp_score"])

        if u.get("last_garp_audit_time"):
            base["last_garp_audit_time"] = _normalize_ist_seconds(u["last_garp_audit_time"])
        elif u.get("garp_score") is not None or not missing_bool:
            base["last_garp_audit_time"] = _normalize_ist_seconds(ts_ist)
        elif base.get("last_garp_audit_time"):
            base["last_garp_audit_time"] = _normalize_ist_seconds(base["last_garp_audit_time"])

        prev_fails = int(base.get("consecutive_fetch_failures") or 0)
        if "consecutive_fetch_failures" in u and u["consecutive_fetch_failures"] is not None:
            base["consecutive_fetch_failures"] = int(u["consecutive_fetch_failures"])
        else:
            base["consecutive_fetch_failures"] = (prev_fails + 1) if missing_bool else 0

        base["updated_at"] = _normalize_ist_seconds(ts_ist)
        merged_by_ticker[t] = base

    prepared = list(merged_by_ticker.values())
    if not prepared:
        return {"status": "skipped", "count": 0}

    url = f"{SUPABASE_URL}/rest/v1/stock_audit_metadata?on_conflict=ticker"
    try:
        resp = requests.post(url, headers=headers, json=prepared, timeout=15)
        if resp.status_code in (200, 201, 204):
            return {"status": "success", "count": len(prepared)}
        logger.error("Failed upserting stock_audit_metadata (%s): %s", resp.status_code, resp.text[:200])
        return {"status": "error", "code": resp.status_code, "error": resp.text[:200]}
    except Exception as e:
        logger.error("Exception upserting stock_audit_metadata: %s", str(e))
        return {"status": "error", "error": str(e)}


def update_missing_fundamentals_flags(updates: list) -> dict:
    """Updates `stock_audit_metadata` flags for tickers."""
    return upsert_stock_audit_metadata(updates)


def get_stock_audit_metadata(limit: int = 1200) -> list:
    """Fetches mutable audit metadata rows ordered by missing_fundamentals DESC, last_garp_audit_time ASC."""
    if not is_configured():
        return []
    url = (
        f"{SUPABASE_URL}/rest/v1/stock_audit_metadata"
        f"?order=missing_fundamentals.desc,last_garp_audit_time.asc.nullsfirst&limit={limit}"
    )
    headers = {"apikey": SUPABASE_KEY, "Authorization": f"Bearer {SUPABASE_KEY}"}
    try:
        resp = requests.get(url, headers=headers, timeout=15)
        return resp.json() if resp.status_code == 200 else []
    except Exception as e:
        logger.warning("Could not fetch stock_audit_metadata: %s", e)
        return []
