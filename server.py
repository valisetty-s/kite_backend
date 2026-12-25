"""
server.py — The Morning Ledger's backend

Endpoints:
1. POST /api/kite/exchange — Completes Kite Connect OAuth (multi-profile).
2. GET /api/groww/holdings — Fetches Groww holdings (multi-profile).
3. GET /api/news — Fetches Google News RSS for one company.
4. GET /api/quotes — Returns live price and % change from Yahoo Finance.
5. GET /api/fundamentals — Returns trailing PE, P/B, Debt, ROCE, OPM, CFO/EBITDA, Capex/CWIP.
6. GET /api/fundamentals/roce — Returns ROCE & Debt Ratio calculated from balance sheets.
7. GET /api/market/global-cues — Overnight macro cues synthesized by Gemini.
8. POST /api/ai/briefing — Single-stock 1-minute AI briefing using Gemini.
"""

import hashlib
import os
import logging
import sys
import json
import time
import re
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError
from urllib.parse import quote
from datetime import datetime, timedelta, timezone

import feedparser
import requests
import yfinance as yf
from flask import Flask, jsonify, request
from flask_cors import CORS
from bs4 import BeautifulSoup

import supabase_service

logging.basicConfig(
    level=logging.DEBUG,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler('/tmp/morning-ledger.log', mode='a')
    ]
)
logger = logging.getLogger(__name__)

app = Flask(__name__)
CORS(
    app,
    resources={r"/api/*": {"origins": "*"}},
    allow_headers=["Content-Type", "Authorization", "X-Kite-Version"],
    methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
)

KITE_API_KEY = os.environ.get("KITE_API_KEY", "").strip()
KITE_API_SECRET = os.environ.get("KITE_API_SECRET", "").strip()
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
MFFORECAST_RAPIDAPI_KEY = os.environ.get("MFFORECAST_RAPIDAPI_KEY", "").strip()
MFFORECAST_RAPIDAPI_HOST = os.environ.get("MFFORECAST_RAPIDAPI_HOST", "mf-forecast.p.rapidapi.com").strip()
MFFORECAST_RAPIDAPI_URL = os.environ.get("MFFORECAST_RAPIDAPI_URL", "").strip()

KITE_SESSION_TOKEN_URL = "https://api.kite.trade/session/token"
KITE_HOLDINGS_URL = "https://api.kite.trade/portfolio/holdings"
KITE_MF_HOLDINGS_URL = "https://api.kite.trade/mf/holdings"

# Benchmark constituent holdings for popular Indian small-cap and core mutual funds
KNOWN_MF_CONSTITUENTS = {}

# In-memory session store per profile: { "self": {"access_token": ..., "api_key": ...}, "wife": ... }
profile_sessions = {}

# Ticker/Slug mappings for Screener & BSE
SCREENER_SYMBOL_OVERRIDES = {
    "VIKRAMTH": "530477",
    "VIKRAMTHERMO": "530477",
    "STLTECH-BE": "STLTECH",
    "QPOWER-BE": "544158",
    "MILKYMIST-BE": "MILKYMIST",
}


def _normalize_profile(raw_profile):
    p = (raw_profile or "self").strip().lower()
    if p in ("spouse", "wife", "deepthi"):
        return "wife"
    if p in ("self", "satish"):
        return "self"
    return re.sub(r"[^a-z0-9_-]", "_", p) or "self"


def _resolve_kite_credentials(profile="self"):
    p_norm = _normalize_profile(profile)
    p_upper = p_norm.upper()

    api_key = (
        os.environ.get(f"KITE_API_KEY_{p_upper}", "").strip()
        or (os.environ.get("KITE_API_KEY_SELF", "").strip() if p_norm == "self" else "")
        or KITE_API_KEY
    )
    api_secret = (
        os.environ.get(f"KITE_API_SECRET_{p_upper}", "").strip()
        or (os.environ.get("KITE_API_SECRET_SELF", "").strip() if p_norm == "self" else "")
        or KITE_API_SECRET
    )
    return p_norm, api_key, api_secret


NEWS_FETCH_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
}

UNK_SOURCES = [
    "simply wall st", "zacks", "investorplace", "tipranks",
    "motley fool", "dsij", "dalal street investment journal",
    "tradingview", "goodreturns", "good returns", "scanx",
    "scanx.trade", "equitybulls", "capital market"
]

global_cues_cache = {"timestamp": 0, "data": None}
fundamentals_cache = {}  # { symbol: {"timestamp": float, "data": dict} }
mf_constituents_cache = {}  # { cache_key: {"timestamp": float, "data": dict} }

MF_CONSTITUENTS_TTL_SECONDS = 30 * 24 * 3600  # 30 days (SEBI monthly disclosure cadence)


def _normalize_mf_ticker(raw_sym):
    sym = str(raw_sym or "").strip().upper()
    sym = re.sub(r"-(BE|SM|IL|BL|N1|N2|EQ|BO|T|X|Z)$", "", sym)
    sym = re.sub(r"\.(NS|BO)$", "", sym)
    return sym.strip()


def _get_supabase_mf_constituents(isin, scheme_name):
    """Reads cached monthly MF constituents from Supabase `mf_constituents` if present & fresh."""
    if not supabase_service.is_configured():
        return None
    headers = {
        "apikey": supabase_service.SUPABASE_KEY,
        "Authorization": f"Bearer {supabase_service.SUPABASE_KEY}",
    }
    filters = []
    if isin:
        filters.append(f"isin=eq.{quote(isin.strip().upper())}")
    if scheme_name:
        filters.append(f"scheme_name=eq.{quote(scheme_name.strip())}")
    for flt in filters:
        try:
            url = f"{supabase_service.SUPABASE_URL}/rest/v1/mf_constituents?{flt}&order=weight_pct.desc&limit=250"
            resp = requests.get(url, headers=headers, timeout=10)
            if resp.status_code == 200:
                rows = resp.json()
                if isinstance(rows, list) and len(rows) > 0:
                    updated_at = rows[0].get("updated_at") or ""
                    try:
                        dt = datetime.fromisoformat(str(updated_at).replace("Z", "+00:00"))
                        if dt.tzinfo is None:
                            dt = dt.replace(tzinfo=timezone.utc)
                        age_sec = (datetime.now(timezone.utc) - dt).total_seconds()
                        if age_sec > MF_CONSTITUENTS_TTL_SECONDS:
                            continue
                    except Exception:
                        pass
                    holdings = [
                        {
                            "ticker": _normalize_mf_ticker(r.get("ticker")),
                            "company": (r.get("company") or r.get("ticker") or "").strip(),
                            "weight_pct": round(float(r.get("weight_pct") or 0), 2),
                        }
                        for r in rows
                        if _normalize_mf_ticker(r.get("ticker")) and float(r.get("weight_pct") or 0) > 0
                    ]
                    if holdings:
                        return {
                            "holdings": holdings,
                            "source_note": f"Cached Supabase SEBI disclosure ({rows[0].get('disclosure_period') or 'monthly'})",
                        }
        except Exception as e:
            logger.debug(f"Supabase mf_constituents lookup skipped: {e}")
    return None


def _upsert_supabase_mf_constituents(isin, scheme_name, holdings, source_note=""):
    """Persists MF stock constituents in Supabase `mf_constituents` for 30-day reuse."""
    if not supabase_service.is_configured() or not holdings:
        return
    headers = supabase_service._get_headers()
    now_iso = supabase_service._now_ist_iso()
    period_tag = datetime.now(supabase_service.IST_TZ).strftime("%Y-%m")
    key_isin = (isin or scheme_name or "UNKNOWN").strip().upper()
    payload = []
    seen = set()
    for h in holdings:
        t = _normalize_mf_ticker(h.get("ticker"))
        if not t or t in seen:
            continue
        seen.add(t)
        payload.append({
            "isin": key_isin,
            "scheme_name": (scheme_name or key_isin).strip(),
            "ticker": t,
            "company": (h.get("company") or t).strip(),
            "weight_pct": round(float(h.get("weight_pct") or 0), 2),
            "disclosure_period": period_tag,
            "source_note": (source_note or "mf-forecast")[:160],
            "updated_at": now_iso,
        })
    if not payload:
        return
    try:
        url = f"{supabase_service.SUPABASE_URL}/rest/v1/mf_constituents?on_conflict=isin,ticker"
        resp = requests.post(url, headers=headers, json=payload, timeout=15)
        if resp.status_code not in (200, 201, 204):
            logger.debug(f"Supabase mf_constituents upsert returned {resp.status_code}: {resp.text[:160]}")
    except Exception as e:
        logger.debug(f"Supabase mf_constituents upsert skipped: {e}")


def _fetch_mfforecast_constituents(scheme_name, isin):
    """Calls RapidAPI MF Forecast (if configured) to get underlying stock holdings."""
    if not MFFORECAST_RAPIDAPI_KEY:
        return None
    headers = {
        "X-RapidAPI-Key": MFFORECAST_RAPIDAPI_KEY,
        "X-RapidAPI-Host": MFFORECAST_RAPIDAPI_HOST,
        "Accept": "application/json",
    }
    candidate_urls = []
    if MFFORECAST_RAPIDAPI_URL:
        candidate_urls.append((MFFORECAST_RAPIDAPI_URL, {"isin": isin, "scheme": scheme_name}))
    else:
        base = f"https://{MFFORECAST_RAPIDAPI_HOST}"
        if isin:
            candidate_urls.append((f"{base}/holdings", {"isin": isin}))
            candidate_urls.append((f"{base}/fund/holdings", {"isin": isin}))
        if scheme_name:
            candidate_urls.append((f"{base}/holdings", {"query": scheme_name}))
            candidate_urls.append((f"{base}/search", {"q": scheme_name}))

    for url, params in candidate_urls:
        clean_params = {k: v for k, v in params.items() if v}
        try:
            resp = requests.get(url, headers=headers, params=clean_params, timeout=12)
            if resp.status_code != 200:
                continue
            data = resp.json()
            raw_items = (
                (data.get("holdings") if isinstance(data, dict) else None)
                or (data.get("portfolio") if isinstance(data, dict) else None)
                or (data.get("data", {}).get("holdings") if isinstance(data, dict) and isinstance(data.get("data"), dict) else None)
                or (data.get("data") if isinstance(data, dict) and isinstance(data.get("data"), list) else None)
                or (data if isinstance(data, list) else [])
            )
            parsed = []
            for it in raw_items:
                if not isinstance(it, dict):
                    continue
                sym = _normalize_mf_ticker(it.get("ticker") or it.get("symbol") or it.get("nse_symbol") or it.get("stock_symbol"))
                wt = it.get("weight_pct") or it.get("weight") or it.get("allocation_pct") or it.get("percentage")
                try:
                    wt_num = float(wt)
                except (TypeError, ValueError):
                    wt_num = None
                if sym and wt_num is not None and wt_num > 0:
                    parsed.append({
                        "ticker": sym,
                        "company": str(it.get("company") or it.get("stock_name") or it.get("name") or sym).strip(),
                        "weight_pct": round(wt_num, 2),
                    })
            if parsed:
                return {
                    "holdings": parsed,
                    "source_note": f"MF Forecast API ({MFFORECAST_RAPIDAPI_HOST})",
                }
        except Exception as e:
            logger.debug(f"MF Forecast attempt failed for {url}: {e}")
    return None


def call_gemini(prompt):
    """
    Calls Gemini API with automatic model routing:
    Attempts primary gemini-3.8-flash, falls back to gemini-3.5-flash-lite on 503/timeout.
    """
    if not GEMINI_API_KEY:
        raise ValueError("GEMINI_API_KEY environment variable is missing on backend")

    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {
            "temperature": 0.2,
            "responseMimeType": "application/json"
        }
    }

    endpoints = [
        ("gemini-3.8-flash", f"https://generativelanguage.googleapis.com/v1beta/models/gemini-3.8-flash:generateContent?key={GEMINI_API_KEY}", 35),
        ("gemini-3.5-flash-lite", f"https://generativelanguage.googleapis.com/v1beta/models/gemini-3.5-flash-lite:generateContent?key={GEMINI_API_KEY}", 25)
    ]

    last_error = None
    for model_name, url, timeout_secs in endpoints:
        logger.info(f"Attempting Gemini API using {model_name}...")
        try:
            resp = requests.post(url, json=payload, timeout=timeout_secs)

            if resp.status_code in (503, 429):
                logger.warning(f"{model_name} returned {resp.status_code}. Routing to fallback...")
                last_error = f"HTTP {resp.status_code}"
                continue

            data = resp.json()
            if resp.status_code != 200:
                logger.error(f"{model_name} error: {data}")
                last_error = str(data)
                continue

            return data["candidates"][0]["content"]["parts"][0]["text"]

        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as e:
            logger.warning(f"Connection/Timeout on {model_name}: {e}. Routing to fallback...")
            last_error = str(e)
            continue
        except Exception as e:
            raise e

    raise Exception(f"All Gemini models unavailable. Last error: {last_error}")


@app.after_request
def add_cors_headers(response):
    origin = request.headers.get("Origin") or "*"
    response.headers["Access-Control-Allow-Origin"] = origin if origin != "null" else "*"
    response.headers["Vary"] = "Origin"
    response.headers["Access-Control-Allow-Headers"] = "Content-Type, Authorization, X-Kite-Version"
    response.headers["Access-Control-Allow-Methods"] = "GET, POST, PUT, DELETE, OPTIONS"
    return response


@app.route("/healthz", methods=["GET"])
def healthz():
    return jsonify({"status": "ok"})


@app.route("/logs", methods=["GET"])
def get_logs():
    try:
        tail = int(request.args.get("tail", 200))
        with open('/tmp/morning-ledger.log', 'r') as f:
            lines = f.readlines()
        recent_lines = lines[-tail:] if len(lines) > tail else lines
        return jsonify({
            "status": "ok",
            "total_lines": len(lines),
            "returned_lines": len(recent_lines),
            "logs": ''.join(recent_lines)
        })
    except FileNotFoundError:
        return jsonify({"status": "ok", "message": "Log file not yet created"})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/market/global-cues", methods=["GET"])
def global_cues():
    global global_cues_cache
    if time.time() - global_cues_cache["timestamp"] < 1800 and global_cues_cache["data"]:
        return jsonify(global_cues_cache["data"])

    if not GEMINI_API_KEY:
        return jsonify({"error": "GEMINI_API_KEY is not configured on the backend"}), 500

    indices = {
        "USA_S&P500": "^GSPC",
        "USA_Nasdaq": "^IXIC",
        "Japan_Nikkei": "^N225",
        "China_HangSeng": "^HSI",
        "Korea_Kospi": "^KS11"
    }

    market_data = {}
    with ThreadPoolExecutor(max_workers=5) as pool:
        futures = {pool.submit(_fetch_one_quote, sym): name for name, sym in indices.items()}
        for fut in futures:
            name = futures[fut]
            try:
                res = fut.result()
                market_data[name] = res
            except Exception:
                market_data[name] = "Data unavailable"

    query = quote('"global markets" OR "US tech stocks" OR "Federal Reserve" when:1d')
    rss_url = f"https://news.google.com/rss/search?q={query}&hl=en-US&gl=US&ceid=US:en"
    news_titles = []
    try:
        resp = requests.get(rss_url, headers=NEWS_FETCH_HEADERS, timeout=10)
        parsed = feedparser.parse(resp.content)
        news_titles = [e.get("title") for e in parsed.entries[:5]]
    except Exception:
        pass

    prompt = f"Market Data Snapshots: {market_data}\nRecent Macro News: {news_titles}\n"
    prompt += """
You are an institutional macro equity strategist for Indian equity markets.
Analyze the provided global market closes and overnight headlines. Synthesize the cross-market spillover into Indian sectors.
Provide a JSON response EXACTLY matching this schema:
{
  "global_headlines": ["Concise bullet 1 on global theme", "Concise bullet 2"],
  "indian_impact": "Expected sentiment for Nifty opening and specific impacted sectors in 1 sentence.",
  "usa_market": "1 sentence S&P/Nasdaq recap.",
  "china_market": "1 sentence Hang Seng summary.",
  "japan_market": "1 sentence Nikkei summary.",
  "korea_market": "1 sentence KOSPI summary."
}
"""
    try:
        response_text = call_gemini(prompt)
        result = json.loads(response_text)
        final_data = {"status": "success", "cues": result}
        global_cues_cache["timestamp"] = time.time()
        global_cues_cache["data"] = final_data
        return jsonify(final_data)
    except Exception as e:
        logger.error(f"Global cues error: {str(e)}")
        return jsonify({"error": str(e)}), 500


@app.route("/api/ai/briefing", methods=["POST"])
def ai_briefing():
    body = request.get_json() or {}
    symbol = body.get("symbol", "").strip()
    company = body.get("company", "").strip()
    tier = body.get("tier", "Watch").strip()
    garp_score = body.get("garp_score")
    trend = body.get("trend", "unknown")
    action_signal = body.get("action_signal")
    fundamentals = body.get("fundamentals", {})
    news = body.get("news", [])

    if not GEMINI_API_KEY:
        return jsonify({"error": "GEMINI_API_KEY is not configured on the backend"}), 500

    fund_str = json.dumps(fundamentals) if fundamentals else "Live metrics unavailable"

    prompt = f"You are an institutional equity research assistant doing a fast Thesis-Check on Indian stock {company} ({symbol}).\n"
    prompt += f"Dashboard Signals: GARP Score={garp_score}/100 | Trend={trend} | Action Signal={action_signal or 'None'} | Tier={tier}\n"
    prompt += f"Screener Fundamentals: {fund_str}\n"
    prompt += "Recent News Headlines:\n"
    if news:
        for n in news[:5]:
            prompt += f"- {n.get('title')}\n"
    else:
        prompt += "- No recent headlines found.\n"

    prompt += """
Provide a structured JSON response EXACTLY matching this schema:
{
  "news_materiality": "HIGH or LOW",
  "business_summary": "1 concise sentence explaining what the company produces or does.",
  "what_changed": "1 concise sentence summarizing ONLY material news (earnings, order wins, capex, regulatory/governance action). If headlines are routine price chatter or empty, state 'No material thesis-changing news in recent headlines.'",
  "key_watchpoint": "1 specific, actionable watchpoint grounded in the actual numbers provided (e.g. stretched PEG, weak CFO/EBITDA <50%, heavy CWIP/capex execution, debt, or broken 200-DMA trend)."
}

RULES:
- Set news_materiality to "HIGH" ONLY if headlines contain earnings results, major contract/order wins, capex/expansion milestones, M&A, promoter/governance flags, or regulatory actions. Otherwise set "LOW".
- Do NOT invent numbers. Reference the provided fundamentals (P/E, PEG, ROCE, OPM, CFO/EBITDA, Capex/CWIP) when writing key_watchpoint.
"""
    try:
        response_text = call_gemini(prompt)
        result = json.loads(response_text)
        return jsonify({"status": "success", "briefing": result})
    except Exception as e:
        logger.error(f"AI briefing error: {str(e)}")
        return jsonify({"error": str(e)}), 500


def _parse_screener_num(text):
    if not text:
        return None
    cleaned = re.sub(r"[^\d.\-]", "", text.replace(",", ""))
    try:
        return float(cleaned) if cleaned else None
    except ValueError:
        return None


def _clamp_q_val(val):
    if val is None:
        return None
    try:
        n = float(val)
    except (ValueError, TypeError):
        return None
    if n != n or n in (float("inf"), float("-inf")):
        return None
    return round(max(-9999.99, min(9999.99, n)), 2)


def _parse_quarter_label(header_text):
    text = (header_text or "").strip()
    match = re.search(r"(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[\s\-_]*(\d{4}|\d{2})", text, re.IGNORECASE)
    if not match:
        return text
    mon = match.group(1).capitalize()
    yr_str = match.group(2)
    yr = int(yr_str) if len(yr_str) == 4 else int("20" + yr_str)

    month_map = {
        "Apr": ("Q1", yr + 1), "May": ("Q1", yr + 1), "Jun": ("Q1", yr + 1),
        "Jul": ("Q2", yr + 1), "Aug": ("Q2", yr + 1), "Sep": ("Q2", yr + 1),
        "Oct": ("Q3", yr + 1), "Nov": ("Q3", yr + 1), "Dec": ("Q3", yr + 1),
        "Jan": ("Q4", yr),     "Feb": ("Q4", yr),     "Mar": ("Q4", yr),
    }
    q, fy_yr = month_map.get(mon, ("Q", yr))
    short_fy = str(fy_yr)[-2:]
    return f"FY{short_fy}-{q}"


def _resolve_screener_slugs(clean_sym, headers):
    discovered = []
    try:
        r = requests.get(
            f"https://www.screener.in/api/company/search/?q={quote(clean_sym)}",
            headers=headers,
            timeout=6,
        )
        if r.status_code == 200:
            items = r.json() if isinstance(r.json(), list) else []
            for it in items[:4]:
                u = (it.get("url") or "").strip()
                m = re.search(r"/company/([^/]+)/", u)
                if m:
                    discovered.append(m.group(1))
    except Exception as e:
        logger.debug(f"Screener search API lookup failed for {clean_sym}: {e}")
    return discovered


def _fetch_screener_fundamentals(symbol, fallback_price=None):
    """Scrapes public Screener.in page with consolidated, standalone & search-slug attempts."""
    clean_sym = re.sub(r"-(BE|SM|IL|BL|N1|N2)$", "", symbol.upper())
    slug = SCREENER_SYMBOL_OVERRIDES.get(clean_sym, clean_sym)

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                      "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    }

    soup = None
    slug_candidates = [slug]
    if slug != clean_sym:
        slug_candidates.append(clean_sym)

    urls_to_try = []
    for s in slug_candidates:
        urls_to_try.append(f"https://www.screener.in/company/{s}/consolidated/")
        urls_to_try.append(f"https://www.screener.in/company/{s}/")

    for url in urls_to_try:
        try:
            resp = requests.get(url, headers=headers, timeout=12)
            if resp.status_code == 200:
                candidate = BeautifulSoup(resp.text, "html.parser")
                if candidate.select("#top-ratios li"):
                    soup = candidate
                    break
        except Exception as e:
            logger.warning(f"Error fetching Screener URL {url}: {e}")

    if not soup:
        for s in _resolve_screener_slugs(clean_sym, headers):
            for suffix in ("consolidated/", ""):
                u = f"https://www.screener.in/company/{s}/{suffix}"
                try:
                    resp = requests.get(u, headers=headers, timeout=12)
                    if resp.status_code == 200:
                        candidate = BeautifulSoup(resp.text, "html.parser")
                        if candidate.select("#top-ratios li"):
                            soup = candidate
                            break
                except Exception:
                    pass
            if soup:
                break

    if not soup:
        return None

    ratios = {}
    for li in soup.select("#top-ratios li"):
        name_el = li.select_one(".name")
        val_el = li.select_one(".value")
        if name_el and val_el:
            name_txt = name_el.get_text(strip=True)
            ratios[name_txt] = _parse_screener_num(val_el.get_text(" ", strip=True))

    curr_price = ratios.get("Current Price") or (float(fallback_price) if fallback_price else None)
    book_val = ratios.get("Book Value")
    price_to_book = round(curr_price / book_val, 2) if (curr_price and book_val and book_val > 0) else None
    market_cap = ratios.get("Market Cap")
    market_cap_abs = market_cap * 1e7 if market_cap is not None else None

    # Primary P/E from Screener's Stock P/E ratio
    trailing_pe = ratios.get("Stock P/E")

    # If Stock P/E was blank or not listed, compute P/E from Market Cap / TTM Net Profit
    if (trailing_pe is None or trailing_pe <= 0) and market_cap:
        try:
            pl_section = soup.select_one("#profit-loss")
            if pl_section:
                for tr in pl_section.select("tbody tr"):
                    tds = tr.select("td")
                    if tds and "Net Profit" in tds[0].get_text(strip=True):
                        vals = [_parse_screener_num(td.get_text(strip=True)) for td in tds[1:]]
                        valid = [v for v in vals if v is not None]
                        if valid and valid[-1] > 0:
                            trailing_pe = round(market_cap / valid[-1], 2)
                            break
        except Exception as e:
            logger.debug(f"P/E calculation from TTM profit failed: {e}")

    roce = ratios["ROCE"] / 100.0 if ratios.get("ROCE") is not None else None
    roe = ratios["ROE"] / 100.0 if ratios.get("ROE") is not None else None

    rev_growth_ttm = None
    earn_growth_ttm = None
    rev_growth_3y = None
    earn_growth_3y = None
    for table in soup.select("table.ranges-table"):
        header_el = table.select_one("th")
        if not header_el:
            continue
        title = header_el.get_text(strip=True)
        rows = {}
        for tr in table.select("tr")[1:]:
            tds = tr.select("td")
            if len(tds) == 2:
                rows[tds[0].get_text(strip=True).rstrip(":")] = _parse_screener_num(tds[1].get_text(strip=True))
        ttm_val = rows.get("TTM")
        y3_val = rows.get("3 Years")
        if "Sales Growth" in title:
            if ttm_val is not None:
                rev_growth_ttm = ttm_val / 100.0
            if y3_val is not None:
                rev_growth_3y = y3_val / 100.0
        elif "Profit Growth" in title:
            if ttm_val is not None:
                earn_growth_ttm = ttm_val / 100.0
            if y3_val is not None:
                earn_growth_3y = y3_val / 100.0

    order_book_cr = None
    book_to_bill = None
    rev_growth_2q = None
    earn_growth_2q = None
    quarterly_records = []
    q_section = soup.select_one("#quarters")
    if q_section:
        th_els = q_section.select("thead th")
        raw_headers = [th.get_text(strip=True) for th in th_els][1:]
        quarter_periods = [_parse_quarter_label(h) for h in raw_headers]

        q_rows = {}
        for tr in q_section.select("tbody tr"):
            tds = tr.select("td")
            if not tds:
                continue
            label = tds[0].get_text(strip=True).replace("+", "").strip()
            vals = [_parse_screener_num(td.get_text(strip=True)) for td in tds[1:]]
            q_rows[label] = vals

            if len(vals) >= 6 and all(vals[i] is not None for i in (-1, -2, -5, -6)):
                curr_2q = vals[-1] + vals[-2]
                prev_2q = vals[-5] + vals[-6]
                if prev_2q > 0:
                    yoy_2q = round((curr_2q - prev_2q) / prev_2q, 4)
                    if label in ("Sales", "Revenue"):
                        rev_growth_2q = yoy_2q
                    elif label == "Net Profit":
                        earn_growth_2q = yoy_2q

        sales_vals = q_rows.get("Sales") or q_rows.get("Revenue") or []
        pat_vals = q_rows.get("Net Profit") or []
        opm_vals = q_rows.get("OPM %") or []

        num_quarters = len(quarter_periods)
        for idx in range(num_quarters):
            q_period = quarter_periods[idx]
            if not q_period:
                continue

            rev_curr = sales_vals[idx] if idx < len(sales_vals) else None
            pat_curr = pat_vals[idx] if idx < len(pat_vals) else None
            opm_curr = opm_vals[idx] if idx < len(opm_vals) else None

            rev_yoy = None
            if idx >= 4 and rev_curr is not None:
                rev_prev = sales_vals[idx - 4] if (idx - 4) < len(sales_vals) else None
                if rev_prev and rev_prev > 0:
                    rev_yoy = round(((rev_curr - rev_prev) / rev_prev) * 100, 2)

            pat_yoy = None
            if idx >= 4 and pat_curr is not None:
                pat_prev = pat_vals[idx - 4] if (idx - 4) < len(pat_vals) else None
                if pat_prev and pat_prev > 0:
                    pat_yoy = round(((pat_curr - pat_prev) / pat_prev) * 100, 2)

            quarterly_records.append({
                "ticker": clean_sym,
                "quarter_period": q_period,
                "revenue_growth_yoy": _clamp_q_val(rev_yoy),
                "pat_growth_yoy": _clamp_q_val(pat_yoy),
                "opm_pct": _clamp_q_val(opm_curr),
                "roce_pct": _clamp_q_val(roce * 100) if roce is not None else None,
                "order_book_cr": order_book_cr,
                "book_to_bill": book_to_bill,
                "reported_date": None
            })

    rev_growth = rev_growth_2q if rev_growth_2q is not None else (rev_growth_ttm if rev_growth_ttm is not None else rev_growth_3y)
    earn_growth = earn_growth_2q if earn_growth_2q is not None else (earn_growth_ttm if earn_growth_ttm is not None else earn_growth_3y)

    operating_margin = None
    ebitda_3y_vals = []
    pl_section = soup.select_one("#profit-loss")
    if pl_section:
        pl_headers = [th.get_text(strip=True).upper() for th in pl_section.select("thead th")][1:]
        has_ttm = bool(pl_headers and "TTM" in pl_headers[-1])
        for tr in pl_section.select("tbody tr"):
            tds = tr.select("td")
            if not tds:
                continue
            row_label = tds[0].get_text(strip=True).replace("+", "").strip()
            if "OPM %" in row_label:
                vals = [_parse_screener_num(td.get_text(strip=True)) for td in tds[1:]]
                valid = [v for v in vals if v is not None]
                if valid:
                    operating_margin = valid[-1] / 100.0
            elif row_label == "Operating Profit":
                raw_tds = tds[1:-1] if has_ttm else tds[1:]
                vals = [_parse_screener_num(td.get_text(strip=True)) for td in raw_tds]
                valid = [v for v in vals if v is not None]
                if len(valid) >= 2:
                    ebitda_3y_vals = valid[-3:]

    cfo_to_ebitda = None
    cf_section = soup.select_one("#cash-flow")
    if cf_section and ebitda_3y_vals:
        for tr in cf_section.select("tbody tr"):
            tds = tr.select("td")
            if not tds:
                continue
            row_label = tds[0].get_text(strip=True).replace("+", "").strip()
            if "Cash from Operating Activity" in row_label:
                vals = [_parse_screener_num(td.get_text(strip=True)) for td in tds[1:]]
                valid = [v for v in vals if v is not None]
                n = min(len(valid), len(ebitda_3y_vals))
                if n >= 2:
                    cfo_sum = sum(valid[-n:])
                    ebitda_sum = sum(ebitda_3y_vals[-n:])
                    if ebitda_sum > 0:
                        cfo_to_ebitda = round(cfo_sum / ebitda_sum, 2)
                break

    debt_ratio = None
    debt_to_equity = None
    total_debt = None
    fixed_asset_ratio = None
    cwip_ratio = None
    is_capex_heavy = False
    bs_section = soup.select_one("#balance-sheet")
    if bs_section:
        bs_rows = {}
        for tr in bs_section.select("tbody tr"):
            tds = tr.select("td")
            if len(tds) > 1:
                label = tds[0].get_text(strip=True).replace("+", "").strip()
                vals = [_parse_screener_num(td.get_text(strip=True)) for td in tds[1:]]
                valid = [v for v in vals if v is not None]
                if valid:
                    bs_rows[label] = valid[-1]
        borrowings = bs_rows.get("Borrowings")
        eq_cap = bs_rows.get("Equity Capital", 0.0) or 0.0
        reserves = bs_rows.get("Reserves", 0.0) or 0.0
        net_worth = eq_cap + reserves
        if borrowings is not None:
            total_debt = borrowings * 1e7
            if net_worth > 0:
                debt_ratio = round(borrowings / net_worth, 2)
                debt_to_equity = round(debt_ratio * 100, 2)

        fixed_assets = bs_rows.get("Fixed Assets", 0.0) or 0.0
        cwip = bs_rows.get("CWIP", 0.0) or 0.0
        total_assets = bs_rows.get("Total Assets")
        if total_assets and total_assets > 0:
            fixed_asset_ratio = round((fixed_assets + cwip) / total_assets, 2)
        if fixed_assets > 0 and cwip > 0:
            cwip_ratio = round(cwip / fixed_assets, 2)
        if (fixed_asset_ratio is not None and fixed_asset_ratio >= 0.40) or (cwip_ratio is not None and cwip_ratio >= 0.15):
            is_capex_heavy = True

    peg_ratio = None
    if trailing_pe and trailing_pe > 0:
        growth_for_peg = None
        candidates = [
            earn_growth_3y,
            rev_growth_3y,
            earn_growth_ttm if (earn_growth_ttm is not None and earn_growth_ttm <= 1.50) else None,
            rev_growth_ttm,
            rev_growth,
        ]
        for candidate in candidates:
            if candidate is not None and candidate > 0:
                growth_for_peg = min(candidate, 1.50)
                break
        if growth_for_peg:
            val = round(trailing_pe / (growth_for_peg * 100), 2)
            peg_ratio = val if val > 0 else None

    promoter_pledge_pct = None
    order_book_cr = None
    book_to_bill = None

    full_text = soup.get_text(" ", strip=True)
    m_pledge = re.search(r"(?:pledged?|encumb\w*)\s*[:\-]?\s*(\d+(?:\.\d+)?)\s*%", full_text, re.IGNORECASE)
    if m_pledge:
        try:
            promoter_pledge_pct = round(float(m_pledge.group(1)), 2)
        except ValueError:
            pass

    sh_section = soup.select_one("#shareholding")
    if sh_section:
        for tr in sh_section.select("tbody tr"):
            tds = tr.select("td")
            if tds:
                lbl = tds[0].get_text(strip=True).lower()
                if "pledge" in lbl:
                    vals = [_parse_screener_num(td.get_text(strip=True)) for td in tds[1:]]
                    valid = [v for v in vals if v is not None]
                    if valid:
                        promoter_pledge_pct = round(valid[-1], 2)
                        break

    m_ob = re.search(r"order\s*book[^0-9]{0,25}(?:rs\.?|inr|₹)?\s*([\d,]+(?:\.\d+)?)\s*(?:cr|crore|crores)", full_text, re.IGNORECASE)
    if m_ob:
        val_ob = _parse_screener_num(m_ob.group(1))
        if val_ob is not None and val_ob > 0:
            order_book_cr = round(val_ob, 2)

    m_btb = re.search(r"book[\s\-]*to[\s\-]*bill[^0-9]{0,20}(\d+(?:\.\d+)?)\s*x?", full_text, re.IGNORECASE)
    if m_btb:
        try:
            book_to_bill = round(float(m_btb.group(1)), 2)
        except ValueError:
            pass

    return {
        "trailing_pe": trailing_pe,
        "forward_pe": None,
        "price_to_book": price_to_book,
        "peg_ratio": peg_ratio,
        "return_on_equity": roe,
        "roce": roce,
        "debt_to_equity": debt_to_equity,
        "debt_ratio": debt_ratio,
        "profit_margin": None,
        "operating_margin": operating_margin,
        "total_debt": total_debt,
        "market_cap": market_cap_abs,
        "industry_pe": None,
        "revenue_growth": rev_growth,
        "earnings_growth": earn_growth,
        "cfo_to_ebitda": cfo_to_ebitda,
        "fixed_asset_ratio": fixed_asset_ratio,
        "cwip_ratio": cwip_ratio,
        "is_capex_heavy": is_capex_heavy,
        "promoter_pledge_pct": promoter_pledge_pct,
        "order_book_cr": order_book_cr,
        "book_to_bill": book_to_bill,
        "quarterly_records": quarterly_records,
    }


import threading
_fund_fetch_lock = threading.Lock()
_last_fund_req_ts = 0.0

@app.route("/api/fundamentals", methods=["GET"])
def fetch_fundamentals():
    global _last_fund_req_ts
    symbol = request.args.get("symbol", "").strip().upper()
    force_refresh = request.args.get("force", "").lower() in ("1", "true", "yes") or request.args.get("refresh", "").lower() in ("1", "true", "yes")

    if not symbol:
        return jsonify({"error": "symbol query parameter is required"}), 400

    clean_sym = re.sub(r"-(BE|SM|IL|BL|N1|N2)$", "", symbol)

    if not force_refresh:
        cached = fundamentals_cache.get(clean_sym) or fundamentals_cache.get(symbol)
        if cached and (time.time() - cached["timestamp"] < 86400):
            return jsonify(cached["data"])

    with _fund_fetch_lock:
        # Re-check cache after acquiring lock
        if not force_refresh:
            cached2 = fundamentals_cache.get(clean_sym) or fundamentals_cache.get(symbol)
            if cached2 and (time.time() - cached2["timestamp"] < 86400):
                return jsonify(cached2["data"])
        elapsed = time.time() - _last_fund_req_ts
        if elapsed < 1.2:
            time.sleep(1.2 - elapsed)
        _last_fund_req_ts = time.time()

    ltp_param = request.args.get("ltp")
    try:
        screener_data = _fetch_screener_fundamentals(clean_sym, fallback_price=ltp_param)
        if screener_data and (
            screener_data.get("trailing_pe") is not None
            or screener_data.get("roce") is not None
            or screener_data.get("operating_margin") is not None
            or screener_data.get("market_cap") is not None
        ):
            payload = {
                "status": "success",
                "symbol": clean_sym,
                "source": "screener",
                "fundamentals": screener_data,
            }
            fundamentals_cache[clean_sym] = {"timestamp": time.time(), "data": payload}
            return jsonify(payload)
    except Exception as e:
        logger.warning(f"Screener lookup failed for {clean_sym}: {e}")

    yahoo_symbol = _to_yahoo_symbol(clean_sym)

    def _blocking_fetch():
        stock = yf.Ticker(yahoo_symbol)
        return stock.info

    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(_blocking_fetch)
            info = future.result(timeout=20)
    except FuturesTimeoutError:
        return jsonify({"error": "Fundamentals lookup timed out."}), 504
    except Exception as e:
        return jsonify({"error": f"Could not fetch fundamentals: {e}"}), 502

    has_price = any(info.get(k) is not None for k in ["currentPrice", "regularMarketPrice", "previousClose", "open"])
    if not info or not has_price:
        return jsonify({"error": f"No data found for {yahoo_symbol}"}), 404

    trailing_pe = info.get("trailingPE")
    if trailing_pe is None and info.get("currentPrice") and info.get("trailingEps"):
        try:
            trailing_pe = round(info["currentPrice"] / info["trailingEps"], 2)
        except ZeroDivisionError:
            trailing_pe = None

    rev_growth = info.get("revenueGrowth")
    earn_growth = info.get("earningsGrowth")
    peg_ratio = info.get("trailingPegRatio") or info.get("pegRatio")
    if peg_ratio is None and trailing_pe and trailing_pe > 0:
        growth_for_peg = earn_growth if (earn_growth and earn_growth > 0) else rev_growth
        if growth_for_peg and growth_for_peg > 0:
            peg_ratio = round(trailing_pe / (growth_for_peg * 100), 2)

    payload = {
        "status": "success",
        "symbol": clean_sym,
        "source": "yahoo",
        "fundamentals": {
            "trailing_pe": trailing_pe,
            "forward_pe": info.get("forwardPE"),
            "price_to_book": info.get("priceToBook"),
            "peg_ratio": peg_ratio,
            "return_on_equity": info.get("returnOnEquity"),
            "debt_to_equity": info.get("debtToEquity"),
            "profit_margin": info.get("profitMargins"),
            "operating_margin": info.get("operatingMargins"),
            "total_debt": info.get("totalDebt"),
            "market_cap": info.get("marketCap"),
            "industry_pe": info.get("industryTrailingPE") or info.get("sectorTrailingPE"),
            "revenue_growth": rev_growth,
            "earnings_growth": earn_growth
        },
    }

    fundamentals_cache[clean_sym] = {"timestamp": time.time(), "data": payload}
    return jsonify(payload)


@app.route("/api/fundamentals/roce", methods=["GET"])
def fetch_roce():
    symbol = request.args.get("symbol", "").strip()
    if not symbol:
        return jsonify({"error": "symbol query parameter is required"}), 400

    yahoo_symbol = _to_yahoo_symbol(symbol)

    def _blocking_fetch():
        stock = yf.Ticker(yahoo_symbol)
        try:
            balance_sheet = stock.balance_sheet
        except Exception:
            balance_sheet = None
        try:
            income_stmt = stock.income_stmt
        except Exception:
            income_stmt = None
        return balance_sheet, income_stmt

    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(_blocking_fetch)
            balance_sheet, income_stmt = future.result(timeout=20)
    except FuturesTimeoutError:
        return jsonify({"error": "ROCE lookup timed out."}), 504
    except Exception as e:
        return jsonify({"error": f"Could not fetch ROCE/Debt Ratio: {e}"}), 502

    roce, debt_ratio = _compute_roce_and_debt_ratio(balance_sheet, income_stmt)

    if roce is None and debt_ratio is None:
        return jsonify({"error": f"Data not available for {yahoo_symbol}"}), 404

    return jsonify({"status": "success", "symbol": symbol, "roce": roce, "debt_ratio": debt_ratio})


def _first_matching_row(df, candidate_labels):
    if df is None or df.empty:
        return None
    for label in candidate_labels:
        if label in df.index:
            try:
                val = df.loc[label].iloc[0]
                return float(val) if val is not None else None
            except (ValueError, TypeError, IndexError):
                continue
    return None


def _compute_roce_and_debt_ratio(balance_sheet, income_stmt):
    total_assets = _first_matching_row(balance_sheet, ["Total Assets"])
    current_liabilities = _first_matching_row(balance_sheet, ["Current Liabilities", "Total Current Liabilities"])
    total_debt = _first_matching_row(balance_sheet, ["Total Debt"])
    ebit = _first_matching_row(income_stmt, ["EBIT", "Operating Income"])

    roce = None
    if ebit is not None and total_assets is not None and current_liabilities is not None:
        capital_employed = total_assets - current_liabilities
        if capital_employed:
            roce = round(ebit / capital_employed, 4)

    debt_ratio = None
    if total_debt is not None and total_assets:
        debt_ratio = round(total_debt / total_assets, 4)

    return roce, debt_ratio


@app.route("/api/quotes", methods=["GET"])
def fetch_quotes():
    symbols_param = request.args.get("symbols", "").strip()
    if not symbols_param:
        return jsonify({"error": "symbols query parameter is required"}), 400

    raw_symbols = [s.strip() for s in symbols_param.split(",") if s.strip()]
    if not raw_symbols:
        return jsonify({"error": "no valid symbols provided"}), 400

    def _do_fetch(raw):
        try:
            yahoo_symbol = _to_yahoo_symbol(raw)
            result = raw, _fetch_one_quote(yahoo_symbol)
            return result
        except Exception as e:
            if ".NS" in str(e) and "-BE" not in raw and "-BO" not in raw:
                try:
                    yahoo_symbol_bse = _to_yahoo_symbol_bse(raw)
                    result = raw, _fetch_one_quote(yahoo_symbol_bse)
                    return result
                except Exception as e2:
                    return raw, {"error": f"{str(e)} / BSE also failed: {str(e2)}"}
            else:
                return raw, {"error": str(e)}

    quotes = {}
    with ThreadPoolExecutor(max_workers=10) as pool:
        futures = {pool.submit(_do_fetch, s): s for s in raw_symbols}
        for future in futures:
            sym, res = future.result()
            quotes[sym] = res

    return jsonify({"status": "success", "quotes": quotes})


def _to_yahoo_symbol(ticker):
    ticker = ticker.strip().upper()
    ticker = re.sub(r"-(BE|SM|IL|BL|N1|N2)$", "", ticker).replace("-BO", "").replace("-EQ", "")
    if ticker.isdigit():
        return f"{ticker}.BO"
    if ticker.endswith(".NS") or ticker.endswith(".BO"):
        return ticker
    return f"{ticker}.NS"


def _to_yahoo_symbol_bse(ticker):
    ticker = ticker.strip().upper()
    ticker = re.sub(r"-(BE|SM|IL|BL|N1|N2)$", "", ticker).replace("-BO", "").replace("-EQ", "")
    if ticker.endswith(".BO"):
        return ticker
    ticker = ticker.replace(".NS", "")
    return f"{ticker}.BO"


def _fetch_one_quote(yahoo_symbol):
    url = "https://query1.finance.yahoo.com/v8/finance/chart/" + yahoo_symbol
    hdrs = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)", "Accept": "application/json"}

    r = requests.get(url, headers=hdrs, params={"range": "1y", "interval": "1d", "includePrePost": "false"}, timeout=12)
    if r.status_code != 200:
        raise ValueError(f"Yahoo HTTP {r.status_code} for {yahoo_symbol}")

    d = r.json()
    result = (d.get("chart", {}).get("result") or [None])[0]
    if not result:
        raise ValueError(f"No chart data for {yahoo_symbol}")

    meta = result.get("meta", {})
    q = (result.get("indicators", {}).get("quote") or [{}])[0]
    timestamps = result.get("timestamp") or []

    last_price = meta.get("regularMarketPrice")
    today_vol = meta.get("regularMarketVolume")
    wk52_high = meta.get("fiftyTwoWeekHigh")
    wk52_low = meta.get("fiftyTwoWeekLow")

    if last_price is None:
        raise ValueError(f"No price for {yahoo_symbol}")

    IST = timezone(timedelta(hours=5, minutes=30))
    today_ist = datetime.now(IST).date()
    raw_closes = q.get("close") or []
    prev_close = meta.get("regularMarketPreviousClose") or meta.get("previousClose")

    if not prev_close:
        for i in range(len(timestamps) - 1, -1, -1):
            if i >= len(raw_closes):
                continue
            c = raw_closes[i]
            if c is None or c == 0:
                continue
            bar_date = datetime.fromtimestamp(timestamps[i], tz=IST).date()
            if bar_date < today_ist:
                prev_close = c
                break

    change_pct = round(((last_price - prev_close) / prev_close) * 100, 2) if prev_close else None
    vol_series = [v for v in (q.get("volume") or []) if v is not None]
    last_20 = vol_series[:-1][-20:]
    avg_vol_20d = int(sum(last_20) / len(last_20)) if len(last_20) >= 5 else None
    volume_vs_avg_pct = volume_flag = None
    if today_vol and avg_vol_20d:
        volume_vs_avg_pct = round((today_vol / avg_vol_20d) * 100, 1)
        volume_flag = "high" if volume_vs_avg_pct >= 150 else ("low" if volume_vs_avg_pct <= 50 else None)

    near_52wk_flag = None
    if wk52_high and wk52_low and last_price:
        near_52wk_flag = ("near-high" if last_price >= wk52_high * 0.98 else "near-low" if last_price <= wk52_low * 1.02 else None)

    valid_closes = [c for c in raw_closes if c is not None and c > 0]
    dma_20 = round(sum(valid_closes[-20:]) / 20, 2) if len(valid_closes) >= 20 else None
    dma_50 = round(sum(valid_closes[-50:]) / 50, 2) if len(valid_closes) >= 50 else None
    dma_200 = round(sum(valid_closes[-200:]) / 200, 2) if len(valid_closes) >= 200 else None

    return {
        "last_price": round(last_price, 2), "prev_close": round(prev_close, 2) if prev_close else None,
        "change_pct": change_pct, "volume": int(today_vol) if today_vol else None,
        "avg_volume_20d": avg_vol_20d, "volume_vs_avg_pct": volume_vs_avg_pct,
        "volume_flag": volume_flag,
        "fifty_two_wk_low": round(wk52_low, 2) if wk52_low else None,
        "fifty_two_wk_high": round(wk52_high, 2) if wk52_high else None,
        "near_52wk_flag": near_52wk_flag,
        "dma_20": dma_20,
        "dma_50": dma_50,
        "dma_200": dma_200,
    }


@app.route("/api/news", methods=["GET"])
def fetch_news_for_company():
    JUNK_SOURCES = [
        "simply wall st", "zacks", "investorplace", "tipranks",
        "motley fool", "dsij", "dalal street investment journal",
        "tradingview", "goodreturns", "good returns", "scanx",
        "scanx.trade", "equitybulls", "capital market"
    ]

    company = request.args.get("company", "").strip().removesuffix("-BE")
    if not company:
        return jsonify({"error": "company query parameter is required"}), 400

    query = quote(f'"{company}" when:7d')
    rss_url = f"https://news.google.com/rss/search?q={query}&hl=en-IN&gl=IN&ceid=IN:en"

    try:
        resp = requests.get(rss_url, headers=NEWS_FETCH_HEADERS, timeout=12)
    except requests.exceptions.RequestException as e:
        return jsonify({"error": f"Could not reach Google News: {e}"}), 502

    if resp.status_code != 200:
        return jsonify({
            "error": f"Google News returned HTTP {resp.status_code}",
            "raw_response_snippet": resp.text[:300],
        }), 502

    try:
        parsed = feedparser.parse(resp.content)
    except Exception as e:
        return jsonify({"error": f"Could not parse RSS response: {e}"}), 502

    articles = []
    now_utc = datetime.utcnow()

    for entry in parsed.entries:
        if len(articles) >= 5:
            break

        raw_title = (entry.get("title") or "").strip()
        title, source = raw_title, "Google News"
        sep_idx = raw_title.rfind(" - ")
        if sep_idx > 0:
            title = raw_title[:sep_idx].strip()
            source = raw_title[sep_idx + 3:].strip()

        if any(junk in source.lower() for junk in JUNK_SOURCES):
            continue

        published_parsed = entry.get("published_parsed")
        if published_parsed:
            try:
                article_dt = datetime(*published_parsed[:6])
                if now_utc - article_dt > timedelta(days=14):
                    continue
            except Exception:
                pass

        articles.append({
            "title": title,
            "source": source,
            "url": entry.get("link", ""),
            "published": entry.get("published", ""),
        })

    return jsonify({
        "status": "success",
        "company": company,
        "count": len(articles),
        "articles": articles,
    })


@app.route("/api/groww/holdings", methods=["GET"])
def fetch_groww_holdings():
    profile = _normalize_profile(request.args.get("profile"))
    p_upper = profile.upper()
    groww_token = (
        os.environ.get(f"GROWW_API_TOKEN_{p_upper}", "").strip()
        or os.environ.get(f"GROWW_ACCESS_TOKEN_{p_upper}", "").strip()
        or os.environ.get("GROWW_API_TOKEN", "").strip()
        or os.environ.get("GROWW_ACCESS_TOKEN", "").strip()
    )

    if not groww_token:
        return jsonify({
            "status": "error",
            "profile": profile,
            "broker": "groww",
            "error": f"Groww token not configured on Render for profile '{profile}'. Set GROWW_API_TOKEN_{p_upper}."
        }), 400

    groww_url = os.environ.get("GROWW_HOLDINGS_URL", "https://api.groww.in/v1/holdings/user").strip()
    try:
        g_resp = requests.get(
            groww_url,
            headers={
                "Authorization": f"Bearer {groww_token}",
                "Accept": "application/json",
                "User-Agent": "Mozilla/5.0",
            },
            timeout=15,
        )
    except requests.exceptions.RequestException as e:
        return jsonify({"status": "error", "profile": profile, "broker": "groww", "error": f"Could not reach Groww API: {e}"}), 502

    if g_resp.status_code != 200:
        return jsonify({
            "status": "error",
            "profile": profile,
            "broker": "groww",
            "error": f"Groww API returned HTTP {g_resp.status_code}",
            "groww_response": g_resp.text[:300],
        }), 400

    try:
        payload = g_resp.json()
    except ValueError:
        return jsonify({"status": "error", "profile": profile, "broker": "groww", "error": "Invalid JSON from Groww API"}), 502

    raw_items = (
        payload.get("holdings")
        or payload.get("data", {}).get("holdings")
        or (payload.get("data") if isinstance(payload.get("data"), list) else [])
        or []
    )
    simplified = []
    for h in raw_items:
        if not isinstance(h, dict):
            continue
        sym = (h.get("trading_symbol") or h.get("tradingsymbol") or h.get("symbol") or h.get("ticker") or "").strip().upper()
        if not sym:
            continue
        qty = float(h.get("quantity") or h.get("qty") or 0)
        avg = float(h.get("average_price") or h.get("avg_price") or h.get("avgPrice") or 0)
        ltp = float(h.get("last_price") or h.get("ltp") or 0)
        simplified.append({
            "ticker": sym,
            "company": h.get("company_name") or h.get("name") or sym,
            "quantity": qty,
            "average_price": avg,
            "last_price": ltp,
            "pnl": round((ltp - avg) * qty, 2) if ltp and avg else 0,
        })

    return jsonify({
        "status": "success",
        "profile": profile,
        "broker": "groww",
        "count": len(simplified),
        "holdings": simplified,
    })


@app.route("/api/kite/exchange", methods=["POST"])
def exchange_and_fetch_holdings():
    body = request.get_json(silent=True) or {}
    request_token = body.get("request_token", "").strip()
    if not request_token:
        return jsonify({"error": "request_token is required"}), 400

    raw_profile = body.get("profile") or "self"
    scope = (body.get("scope") or "").strip().lower()
    is_mf_scope = scope == "mf" or str(raw_profile).lower().endswith("_mf")
    base_profile = re.sub(r"_mf$", "", str(raw_profile), flags=re.IGNORECASE)

    profile_norm, active_key, active_secret = _resolve_kite_credentials(base_profile)
    session_key = f"{profile_norm}_mf" if is_mf_scope else profile_norm
    broker_name = (body.get("broker") or "kite").strip().lower()

    if not active_key or not active_secret:
        return jsonify({
            "error": f"Missing Kite API key / secret for profile '{profile_norm}'. Set KITE_API_KEY_{profile_norm.upper()} and KITE_API_SECRET_{profile_norm.upper()} on Render."
        }), 500

    logger.info(
        "Kite token exchange: profile=%s broker=%s key_prefix=%s secret_len=%d",
        profile_norm,
        broker_name,
        active_key[:6],
        len(active_secret),
    )

    checksum = hashlib.sha256((active_key + request_token + active_secret).encode("utf-8")).hexdigest()

    logger.info(
        "[CHECKPOINT] profile=%s key=%s..%s (len=%d) secret=%s..%s (len=%d) req_tok=%s..%s (len=%d) checksum_prefix=%s",
        profile_norm,
        active_key[:4], active_key[-2:] if len(active_key) >= 2 else "", len(active_key),
        active_secret[:2], active_secret[-2:] if len(active_secret) >= 2 else "", len(active_secret),
        request_token[:4], request_token[-2:] if len(request_token) >= 2 else "", len(request_token),
        checksum[:8],
    )

    try:
        token_resp = requests.post(
            KITE_SESSION_TOKEN_URL,
            headers={"X-Kite-Version": "3"},
            data={"api_key": active_key, "request_token": request_token, "checksum": checksum},
            timeout=15,
        )
    except requests.exceptions.RequestException as e:
        return jsonify({"error": f"Could not reach Kite: {e}"}), 502

    try:
        token_data = token_resp.json()
    except ValueError:
        return jsonify({"error": "Kite returned invalid JSON during exchange."}), 502

    if token_resp.status_code != 200 or token_data.get("status") != "success":
        logger.warning(
            "Kite token exchange rejected (%s) for profile=%s key_prefix=%s: %s",
            token_resp.status_code,
            profile_norm,
            active_key[:6],
            token_data,
        )
        return jsonify({
            "error": f"Kite rejected the token exchange (HTTP {token_resp.status_code}) for profile '{profile_norm}' using key '{active_key[:6]}...'. Verify this API key & secret belong to the Zerodha account logging in and have not expired.",
            "profile": profile_norm,
            "kite_response": token_data,
        }), 400

    access_token = token_data.get("data", {}).get("access_token")
    if not access_token:
        return jsonify({"error": "Missing access_token."}), 502

    session_payload = {
        "access_token": access_token,
        "api_key": active_key,
        "scope": "mf" if is_mf_scope else "equity",
        "updated_at": time.time(),
    }
    profile_sessions[session_key] = session_payload
    try:
        with open(f"/tmp/kite_session_{session_key}.json", "w", encoding="utf-8") as sf:
            json.dump(session_payload, sf)
    except Exception:
        pass

    try:
        holdings_resp = requests.get(
            KITE_HOLDINGS_URL,
            headers={"X-Kite-Version": "3", "Authorization": f"token {active_key}:{access_token}"},
            timeout=15,
        )
    except requests.exceptions.RequestException as e:
        return jsonify({"error": f"Holdings fetch failed: {e}"}), 502

    try:
        holdings_data = holdings_resp.json()
    except ValueError:
        return jsonify({"error": "Kite returned invalid JSON during holdings fetch."}), 502

    if holdings_resp.status_code != 200 or holdings_data.get("status") != "success":
        return jsonify({"error": "Kite rejected the holdings request.", "kite_response": holdings_data}), 400

    simplified = [
        {
            "ticker": h.get("tradingsymbol", ""),
            "exchange": h.get("exchange", ""),
            "quantity": h.get("quantity", 0),
            "average_price": h.get("average_price", 0),
            "last_price": h.get("last_price", 0),
            "pnl": h.get("pnl", 0),
        }
        for h in holdings_data.get("data", [])
    ]

    # Also pull MF holdings right away in the same session
    mf_list = []
    mf_error = None
    try:
        mf_resp = requests.get(
            KITE_MF_HOLDINGS_URL,
            headers={"X-Kite-Version": "3", "Authorization": f"token {active_key}:{access_token}"},
            timeout=15,
        )
        mf_json = mf_resp.json() if mf_resp.text else {}
        if mf_resp.status_code == 200 and mf_json.get("status") == "success" and isinstance(mf_json.get("data"), list):
            mf_list = mf_json["data"]
        else:
            mf_error = mf_json.get("message") or mf_json.get("error") or f"Kite MF API HTTP {mf_resp.status_code}"
            logger.warning(f"Kite MF holdings during exchange: {mf_error}")
    except Exception as e:
        mf_error = str(e)
        logger.warning(f"MF holdings fetch during exchange failed: {e}")

    return jsonify({
        "status": "success",
        "profile": profile_norm,
        "broker": broker_name,
        "count": len(simplified),
        "holdings": simplified,
        "mf_count": len(mf_list),
        "mf_holdings": mf_list,
        "mf_error": mf_error,
        "user": {
            "user_name": token_data["data"].get("user_name", ""),
            "user_id": token_data["data"].get("user_id", ""),
        },
    })


@app.route("/api/kite/mf-holdings", methods=["GET"])
def fetch_kite_mf_holdings():
    """Fetches actual mutual fund holdings from Demat via Kite Connect API using dedicated MF session if available."""
    raw_p = request.args.get("profile") or "self"
    base_p = _normalize_profile(re.sub(r"_mf$", "", str(raw_p), flags=re.IGNORECASE))
    mf_session_key = f"{base_p}_mf"
    strict_mf = request.args.get("dedicated", "").lower() in ("1", "true", "yes")

    session = profile_sessions.get(mf_session_key)
    if not session:
        try:
            with open(f"/tmp/kite_session_{mf_session_key}.json", "r", encoding="utf-8") as sf:
                loaded = json.load(sf)
                if loaded and loaded.get("access_token") and loaded.get("api_key"):
                    session = loaded
                    profile_sessions[mf_session_key] = loaded
        except Exception:
            pass

    if not session and not strict_mf:
        session = profile_sessions.get(base_p)
        if not session:
            try:
                with open(f"/tmp/kite_session_{base_p}.json", "r", encoding="utf-8") as sf:
                    loaded = json.load(sf)
                    if loaded and loaded.get("access_token") and loaded.get("api_key"):
                        session = loaded
                        profile_sessions[base_p] = loaded
            except Exception:
                pass

    if not session or not session.get("access_token"):
        return jsonify({
            "status": "error",
            "profile": base_p,
            "mf_session_key": mf_session_key,
            "error": f"No active dedicated Mutual Funds Kite session for '{base_p}'. Please log in via the Mutual Funds Kite Login button."
        }), 401

    api_key = session["api_key"]
    access_token = session["access_token"]
    try:
        resp = requests.get(
            KITE_MF_HOLDINGS_URL,
            headers={"X-Kite-Version": "3", "Authorization": f"token {api_key}:{access_token}"},
            timeout=15,
        )
        data = resp.json()
        if resp.status_code == 200 and data.get("status") == "success":
            # Also try /mf/instruments to enrich last_price if last_price is 0 or missing in /mf/holdings
            rows = data.get("data") or []
            needs_nav = any((not r.get("last_price")) for r in rows if isinstance(r, dict))
            if needs_nav:
                try:
                    inst_resp = requests.get(
                        "https://api.kite.trade/mf/instruments",
                        headers={"X-Kite-Version": "3", "Authorization": f"token {api_key}:{access_token}"},
                        timeout=15,
                    )
                    if inst_resp.status_code == 200 and inst_resp.text:
                        nav_by_isin = {}
                        for line in inst_resp.text.splitlines()[1:]:
                            cols = line.split(",")
                            if len(cols) >= 15:
                                isin_col = cols[0].strip().upper()
                                lp_col = cols[13].strip()
                                try:
                                    lp_val = float(lp_col)
                                    if isin_col and lp_val > 0:
                                        nav_by_isin[isin_col] = lp_val
                                except ValueError:
                                    pass
                        for r in rows:
                            if isinstance(r, dict) and not r.get("last_price"):
                                sym = str(r.get("tradingsymbol") or "").strip().upper()
                                if sym in nav_by_isin:
                                    r["last_price"] = nav_by_isin[sym]
                except Exception as nav_err:
                    logger.debug(f"MF NAV enrichment skipped: {nav_err}")
            sample_row = rows[0] if rows and isinstance(rows[0], dict) else {}
            logger.info(f"[MF_HOLDINGS_DEBUG] profile={base_p} session_key={mf_session_key} count={len(rows)} sample_keys={list(sample_row.keys())} sample_row={sample_row}")
            if isinstance(data, dict):
                data["_debug"] = {
                    "profile": base_p,
                    "session_key": mf_session_key,
                    "count": len(rows),
                    "sample_keys": list(sample_row.keys()),
                    "sample_row": sample_row
                }
            return jsonify(data)
        logger.warning(f"Kite MF holdings returned {resp.status_code}: {data}")
        return jsonify(data), resp.status_code
    except Exception as e:
        logger.error(f"Error fetching Kite MF holdings: {e}")
        return jsonify({"status": "error", "error": str(e)}), 502


@app.route("/api/mf/constituents", methods=["GET"])
def fetch_mf_constituents():
    """Fetches underlying equity holdings and weights (%) for a mutual fund scheme.
    Resolution order: in-memory cache -> Supabase `mf_constituents` (30d) -> MF Forecast RapidAPI -> Gemini fallback.
    """
    scheme_name = (request.args.get("fund") or request.args.get("scheme") or "").strip()
    isin = (request.args.get("isin") or request.args.get("tradingsymbol") or "").strip()
    force_refresh = (request.args.get("force") or "").strip().lower() in ("1", "true", "yes")
    if not scheme_name and not isin:
        return jsonify({"status": "error", "error": "fund or isin query parameter is required"}), 400

    cache_key = f"{isin.upper()}|{scheme_name.upper()}"
    if not force_refresh:
        mem = mf_constituents_cache.get(cache_key)
        if mem and (time.time() - mem["timestamp"] < MF_CONSTITUENTS_TTL_SECONDS):
            return jsonify(mem["data"])

        sb_hit = _get_supabase_mf_constituents(isin, scheme_name)
        if sb_hit:
            payload = {
                "status": "success",
                "fund": scheme_name,
                "isin": isin,
                "source": "supabase_cache",
                "holdings": sb_hit["holdings"],
                "source_note": sb_hit["source_note"],
            }
            mf_constituents_cache[cache_key] = {"timestamp": time.time(), "data": payload}
            return jsonify(payload)

    # Tier 1 external API: MF Forecast (RapidAPI)
    mf_api_hit = _fetch_mfforecast_constituents(scheme_name, isin)
    if mf_api_hit and mf_api_hit.get("holdings"):
        _upsert_supabase_mf_constituents(isin, scheme_name, mf_api_hit["holdings"], mf_api_hit["source_note"])
        payload = {
            "status": "success",
            "fund": scheme_name,
            "isin": isin,
            "source": "mfforecast_api",
            "holdings": mf_api_hit["holdings"],
            "source_note": mf_api_hit["source_note"],
        }
        mf_constituents_cache[cache_key] = {"timestamp": time.time(), "data": payload}
        return jsonify(payload)

    # Tier 2 fallback: Google News RSS + Gemini synthesis
    cleaned_scheme = re.sub(r"\s*-\s*(DIRECT|REGULAR)\s*PLAN.*$|\s*(DIRECT|REGULAR)\s*(PLAN|GROWTH|IDCW).*$", "", scheme_name, flags=re.IGNORECASE).strip()
    amc_prefix = re.sub(r"\b(SMALL\s*CAP|MID\s*CAP|LARGE\s*CAP|FLEXI\s*CAP|MULTI\s*CAP|LIQUID|FUND).*$", "", cleaned_scheme, flags=re.IGNORECASE).strip()
    search_terms = [
        f'"{cleaned_scheme or isin}" portfolio holdings stocks weight',
        f'{cleaned_scheme or isin} mutual fund top holdings stocks',
        f'{amc_prefix} mutual fund portfolio holdings stocks' if amc_prefix else f'{isin} mutual fund'
    ]
    snippets = []
    seen_titles = set()
    for q_term in search_terms:
        try:
            q_enc = quote(q_term)
            rss_url = f"https://news.google.com/rss/search?q={q_enc}&hl=en-IN&gl=IN&ceid=IN:en"
            resp = requests.get(rss_url, headers=NEWS_FETCH_HEADERS, timeout=10)
            parsed = feedparser.parse(resp.content)
            for e in parsed.entries[:5]:
                t = (e.get("title") or "").strip()
                if t and t not in seen_titles:
                    seen_titles.add(t)
                    snippets.append(t)
        except Exception:
            pass

    if not GEMINI_API_KEY:
        return jsonify({
            "status": "success",
            "fund": scheme_name,
            "isin": isin,
            "holdings": [],
            "source": "none",
            "note": "Set MFFORECAST_RAPIDAPI_KEY (or GEMINI_API_KEY) on backend, or seed Supabase mf_constituents from SEBI disclosures."
        })

    prompt = (
        f"Mutual Fund Scheme: {scheme_name} (ISIN: {isin})\n"
        f"Recent Search Headlines: {snippets}\n"
        "List the well-known Indian equity holdings and approximate/disclosed portfolio weight percentages (%) for this mutual fund scheme "
        "(if it is an equity/hybrid/flexi/small/mid/large-cap fund). If it is a debt/liquid/overnight/gold fund with no equity stock holdings, "
        "return holdings: [] and explain in source_note. Return JSON matching: "
        '{"holdings": [{"ticker": "SYMBOL", "company": "Name", "weight_pct": 1.25}], "source_note": "short note"}'
    )
    try:
        raw_txt = call_gemini(prompt)
        logger.info(f"[MF_CONSTITUENTS_DEBUG] fund={scheme_name} isin={isin} raw_gemini={raw_txt[:600]}")
        parsed_json = json.loads(raw_txt)
        h_list = parsed_json.get("holdings") if isinstance(parsed_json, dict) else []
        if not isinstance(h_list, list):
            h_list = []
        cleaned_h = []
        for item in h_list:
            if not isinstance(item, dict):
                continue
            sym = _normalize_mf_ticker(item.get("ticker") or item.get("symbol") or "")
            wt = item.get("weight_pct")
            try:
                wt_num = float(wt)
            except (TypeError, ValueError):
                wt_num = None
            if sym and wt_num is not None and wt_num > 0:
                cleaned_h.append({
                    "ticker": sym,
                    "company": str(item.get("company") or sym).strip(),
                    "weight_pct": round(wt_num, 2)
                })
        source_note = parsed_json.get("source_note") if isinstance(parsed_json, dict) else "Gemini fallback"
        if cleaned_h:
            _upsert_supabase_mf_constituents(isin, scheme_name, cleaned_h, source_note or "gemini_fallback")
        payload = {
            "status": "success",
            "fund": scheme_name,
            "isin": isin,
            "source": "gemini_fallback",
            "holdings": cleaned_h,
            "source_note": source_note,
            "_debug": {
                "mfforecast_configured": bool(MFFORECAST_RAPIDAPI_KEY),
                "gemini_configured": bool(GEMINI_API_KEY),
                "snippets_count": len(snippets),
                "raw_len": len(raw_txt or ""),
                "raw_preview": (raw_txt or "")[:300]
            }
        }
        if cleaned_h:
            mf_constituents_cache[cache_key] = {"timestamp": time.time(), "data": payload}
        return jsonify(payload)
    except Exception as e:
        logger.warning(f"MF constituents lookup failed for {scheme_name}: {e}")
        return jsonify({
            "status": "success",
            "fund": scheme_name,
            "isin": isin,
            "holdings": [],
            "error": str(e),
            "_debug": {
                "mfforecast_configured": bool(MFFORECAST_RAPIDAPI_KEY),
                "gemini_configured": bool(GEMINI_API_KEY),
                "snippets_count": len(snippets),
                "exception": str(e)
            }
        })


_TICKER_ALIASES = {
    'AARTI PHARMALABS': 'AARTIPHARM',
    'ACUTAAS CHEMICALS': 'ACUTAAS',
    'ADF FOODS': 'ADFFOODS',
    'AEROFLEX': 'AEROFLEX',
    'AEROFLEX INDUSTRIES': 'AEROFLEX',
    'AETHER': 'AETHER',
    'AETHER INDUSTRIES': 'AETHER',
    'AIA ENGINEERING': 'AIAENG',
    'APL APOLLO TUBES': 'APLAPOLLO',
    'APOLLO MICRO': 'APOLLO',
    'APOLLO MICRO SYSTEMS': 'APOLLO',
    'ARROW GREENTECH': 'ARROWGREEN',
    'ASTRA MICROWAVE': 'ASTRAMICRO',
    'ATHER ENERGY': 'ATHERENERG',
    'AXISCADES': 'AXISCADES',
    'AXISCADES TECHNOLOGIES': 'AXISCADES',
    'AZAD ENGINEERING': 'AZAD',
    'BALAMINES': 'BALAMINES',
    'BBOX': 'BBOX',
    'BELRISE': 'BELRISE',
    'BELRISE INDUSTRIES': 'BELRISE',
    'CAMS': 'CAMS',
    'CENTUM': 'CENTUM',
    'CP PLUS': 'CPPLUS',
    'CP PLUS (ADITYA INFOTECH)': 'CPPLUS',
    'CP PLUS ADITYA INFOTECH': 'CPPLUS',
    'DATA PATTERNS': 'DATAPATTNS',
    'DEEP': 'DEEPINDS',
    'DEEP INDUSTRIES': 'DEEPINDS',
    'DEEPAKNTR': 'DEEPAKNTR',
    'DR LAL PATHLABS': 'LALPATHLAB',
    'DR. LAL PATHLABS': 'LALPATHLAB',
    'E2E NETWORKS': 'E2E',
    'ESDS SOFTWARE SOLUTION': 'ESDS',
    'FIEM': 'FIEMIND',
    'FIEM INDUSTRIES': 'FIEMIND',
    'FINEOTEX CHEMICAL': 'FCL',
    'FREDUN PHARMACEUTICALS': 'FREDUN',
    'GARDEN REACH SHIPBUILDERS': 'GRSE',
    'GE VERNOVA T D INDIA': 'GVT&D',
    'GE VERNOVA T&D': 'GVT&D',
    'GE VERNOVA T&D INDIA': 'GVT&D',
    'GNG ELECTRONICS': 'EBGNG',
    'GOLDIAM': 'GOLDIAM',
    'GRAVITA': 'GRAVITA',
    'GRAVITA INDIA': 'GRAVITA',
    'GROWW': 'GROWW',
    'HBL ENGINEERING': 'HBLENGINE',
    'HEG ADVANCED MATERIALS': 'HEGAM',
    'HIMADRI SPECIALITY CHEMICAL': 'HSCL',
    'HONASA CONSUMER': 'HONASA',
    'ICIL': 'ICIL',
    'INDHOTEL': 'INDHOTEL',
    'INDO MIM LTD': 'INDOMIM',
    'INDO-MIM': 'INDOMIM',
    'INDO-MIM LTD': 'INDOMIM',
    'INOXGREEN': 'INOXGREEN',
    'INTERNATIONAL GEMOLOGICAL INSTITUTE': 'IGIL',
    'IZMO': 'IZMO',
    'IZMO LTD': 'IZMO',
    'KALYANKJIL': 'KALYANKJIL',
    'KANOHAR ELECTRICALS': 'KANOHAR',
    'KAYNES': 'KAYNES',
    'KAYNES TECHNOLOGY': 'KAYNES',
    'KMEW': 'KMEW',
    'KRN HEAT EXCHANGER': 'KRN',
    'KSHINTL': 'KSHINTL',
    'LAURUS LABS': 'LAURUSLABS',
    'LE TRAVENUES (IXIGO)': 'IXIGO',
    'LE TRAVENUES TECHNOLOGY': 'IXIGO',
    'LE TRAVENUES TECHNOLOGY (IXIGO)': 'IXIGO',
    'LE TRAVENUES TECHNOLOGY IXIGO': 'IXIGO',
    'LENSKART': 'LENSKART',
    'LENSKART SOLUTIONS': 'LENSKART',
    'MACPOWER CNC MACHINES': 'MACPOWER',
    'MANINDS': 'MANINDS',
    'MANORAMA': 'MANORAMA',
    'MARINE ELECTRICALS': 'MARINE',
    'MARINE ELECTRICALS ( )': 'MARINE',
    'MARINE ELECTRICALS (INDIA)': 'MARINE',
    'MARINE ELECTRICALS INDIA': 'MARINE',
    'MARKSANS PHARMA': 'MARKSANS',
    'MAX HEALTHCARE': 'MAXHEALTH',
    'MIDWESTLTD BE': 'MIDWESTLTD',
    'MIDWESTLTD-BE': 'MIDWESTLTD',
    'MOLBIO DIAGNOSTICS': 'MOLBIO',
    'MTAR': 'MTARTECH',
    'MTAR TECHNOLOGIES': 'MTARTECH',
    'NATIONAL STOCK EXCHANGE': 'NSE',
    'NATIONAL STOCK EXCHANGE (NSE)': 'NSE',
    'NATIONAL STOCK EXCHANGE NSE': 'NSE',
    'NEOGEN CHEMICALS': 'NEOGEN',
    'NETWEB': 'NETWEB',
    'NETWEB TECHNOLOGIES': 'NETWEB',
    'PARAG MILK FOODS': 'PARAGMILK',
    'PARAS DEFENCE': 'PARAS',
    'PEARL GLOBAL': 'PGIL',
    'PEARL GLOBAL INDUSTRIES': 'PGIL',
    'PRECISION WIRES': 'PRECWIRE',
    'PREMIERENE': 'PREMIERENE',
    'PRICOLLTD': 'PRICOLLTD',
    'QUALITY POWER ELECTRICAL': 'QPOWER',
    'RAGHAV PRODUCTIVITY ENHANCERS': 'RPEL',
    'RAMKRISHNA FORGINGS': 'RKFORGE',
    'RATNAVEER': 'RATNAVEER',
    'ROSSELL TECHSYS': 'ROSSTECH',
    'SANSERA ENGINEERING': 'SANSERA',
    'SEDEMAC MECHATRONICS': 'SEDEMAC',
    'SHAILY': 'SHAILY',
    'SHARDA CROPCHEM': 'SHARDACROP',
    'SHILPAMED': 'SHILPAMED',
    'SHIVALIK BIMETAL CONTROLS': 'SBCL',
    'SHRIRAM FINANCE': 'SHRIRAMFIN',
    'SIGMA ADVANCED': 'SIGMAADV',
    'SIGMA ADVANCED SYSTEMS': 'SIGMAADV',
    'SJS': 'SJS',
    'SJS ENTERPRISES': 'SJS',
    'SKY GOLD': 'SKYGOLD',
    'SKY GOLD LTD': 'SKYGOLD',
    'SONA BLW PRECISION': 'SONACOMS',
    'SSWL': 'SSWL',
    'STANDARD GLASS LINING': 'SETL',
    'STANDARD GLASS LINING TECHNOLOGY': 'SETL',
    'STERLITE': 'STLTECH',
    'STERLITE TECHNOLOGIES': 'STLTECH',
    'SUDEEP PHARMA': 'SUDEEPPHRM',
    'SUPRIYA LIFESCIENCE': 'SUPRIYA',
    'SYRMA SGS': 'SYRMA',
    'SYRMA SGS TECHNOLOGY': 'SYRMA',
    'TANFAC': 'TANFACIND',
    'TANFAC INDUSTRIES': 'TANFACIND',
    'TATAELXSI': 'TATAELXSI',
    'TD POWER': 'TDPOWERSYS',
    'TD POWER SYSTEMS': 'TDPOWERSYS',
    'TEMPSENS INSTRUMENTS': 'TEMPSENS',
    'TENNIND': 'TENNIND',
    'THYROCARE': 'THYROCARE',
    'THYROCARE TECHNOLOGIES': 'THYROCARE',
    'TIMETECHNO': 'TIMETECHNO',
    'TIPS MUSIC': 'TIPSMUSIC',
    'TIPS MUSIC LTD': 'TIPSMUSIC',
    'TONBO': 'TONBO',
    'TRANSFORMERS & RECTIFIERS': 'TARIL',
    'TRANSFORMERS RECTIFIERS': 'TARIL',
    'UNIMECH AEROSPACE': 'UNIMECH',
    'UNO MINDA': 'UNOMINDA',
    'VA TECH WABAG': 'WABAG',
    'VIKRAM THERMO': 'VIKRAMTH',
    'VIKRAM THERMO ( )': 'VIKRAMTH',
    'VIKRAM THERMO (INDIA)': 'VIKRAMTH',
    'VIKRAM THERMO INDIA': 'VIKRAMTH',
    'VISHNU CHEMICALS': 'VISHNU',
    'VODAFONE IDEA': 'IDEA',
    'WELSPUN': 'WELCORP',
    'WELSPUN CORP': 'WELCORP',
    'YATHARTH': 'YATHARTH',
    'ZEN': 'ZENTEC',
    'ZEN TECHNOLOGIES': 'ZENTEC',
    'ZYDUS LIFESCIENCES': 'ZYDUSLIFE',
    "MTAR": "MTARTECH",
    "MTARTECH": "MTARTECH",
    "MTAR TECHNOLOGIES": "MTARTECH",
    "MTAR TECH": "MTARTECH",
    "HINDUSTAN AERONAUTICS": "HAL",
    "BHARAT ELECTRONICS": "BEL",
    "LARSEN TOUBRO": "LT",
    "LARSEN AND TOUBRO": "LT",
    "LT": "LT",
    "RELIANCE INDUSTRIES": "RELIANCE",
    "COAL INDIA": "COALINDIA",
    "POWER GRID": "POWERGRID",
    "POWER GRID CORPORATION": "POWERGRID",
    "SOLAR INDUSTRIES": "SOLARINDS",
    "INOX INDIA": "INOXINDIA",
    "MULTI COMMODITY EXCHANGE": "MCX",
    "NIPPON LIFE INDIA": "NAM-INDIA",
    "NIPPON INDIA AMC": "NAM-INDIA",
    "PB FINTECH": "POLICYBZR",
    "MAX FINANCIAL": "MFSL",
    "MAX HEALTHCARE": "MAXHEALTH",
    "CG POWER": "CGPOWER",
    "R R KABEL": "RRKABEL",
    "RR KABEL": "RRKABEL",
    "SHREE CEMENT": "SHREECEM",
    "TRENT": "TRENT",
    "PERSISTENT": "PERSISTENT",
    "COFORGE": "COFORGE",
    "KPIT TECHNOLOGIES": "KPITTECH",
    "TATA ELXSI": "TATAELXSI",
    "DIXON TECHNOLOGIES": "DIXON",
    "KAYNES TECHNOLOGY": "KAYNES",
    "SYRMA SGS": "SYRMA",
    "ASTRAL": "ASTRAL",
    "SUPREME INDUSTRIES": "SUPREMEIND",
    "APL APOLLO": "APLAPOLLO",
    "JINDAL STAINLESS": "JSL",
    "VOLTAS": "VOLTAS",
    "BLUE STAR": "BLUESTARCO",
    "CAMS": "CAMS",
    "KFIN TECHNOLOGIES": "KFINTECH",
    "BSE": "BSE",
    "CDSL": "CDSL",
    "DEEPAK NITRITE": "DEEPAKNTR",
    "SRF": "SRF",
    "NAVIN FLUORINE": "NAVINFLUOR",
    "PI INDUSTRIES": "PIIND",
    "UPL": "UPL",
    "SUN PHARMA": "SUNPHARMA",
    "CIPLA": "CIPLA",
    "DIVIS LABS": "DIVISLAB",
    "DR REDDYS": "DRREDDY",
    "TORRENT PHARMA": "TORNTPHARM",
    "MANKIND PHARMA": "MANKIND",
    "LUPIN": "LUPIN",
    "AUROBINDO PHARMA": "AUROPHARMA",
    "ZYDUS LIFESCIENCES": "ZYDUSLIFE",
    "LAURUS LABS": "LAURUSLABS",
    "GRANULES INDIA": "GRANULES",
    "JB CHEMICALS": "JBCHEPHARM",
    "AJANTA PHARMA": "AJANTPHARM",
    "EICHER MOTORS": "EICHERMOT",
    "MAHINDRA MAHINDRA": "M&M",
    "MARUTI SUZUKI": "MARUTI",
    "TVS MOTOR": "TVSMOTOR",
    "BAJAJ AUTO": "BAJAJ-AUTO",
    "HERO MOTOCORP": "HEROMOTOCO",
    "ASHOK LEYLAND": "ASHOKLEY",
    "UNO MINDA": "UNOMINDA",
    "SONA BLW": "SONACOMS",
    "BHARAT FORGE": "BHARATFORG",
    "BALKRISHNA INDUSTRIES": "BALKRISIND",
    "APOLLO TYRES": "APOLLOTYRE",
    "MRF": "MRF",
    "HDFC BANK": "HDFCBANK",
    "ICICI BANK": "ICICIBANK",
    "AXIS BANK": "AXISBANK",
    "KOTAK MAHINDRA BANK": "KOTAKBANK",
    "STATE BANK OF INDIA": "SBIN",
    "INDUSIND BANK": "INDUSINDBK",
    "BAJAJ FINANCE": "BAJFINANCE",
    "BAJAJ FINSERV": "BAJAJFINSV",
    "CHOLAMANDALAM": "CHOLAFIN",
    "SHRIRAM FINANCE": "SHRIRAMFIN",
    "REC": "RECLTD",
    "PFC": "PFC",
    "IRFC": "IRFC",
    "HDFC AMC": "HDFCAMC",
    "UTI AMC": "UTIAMC",
    "SBI LIFE": "SBILIFE",
    "HDFC LIFE": "HDFCLIFE",
    "ICICI PRUDENTIAL": "ICICIPRULI",
    "INFO EDGE": "NAUKRI",
    "ZOMATO": "ETERNAL",
    "ETERNAL": "ETERNAL",
    "SWIGGY": "SWIGGY",
    "NYKAA": "NYKAA",
    "INTERGLOBE AVIATION": "INDIGO",
    "TITAN": "TITAN",
    "HAVELLS": "HAVELLS",
    "ABB INDIA": "ABB",
    "SIEMENS": "SIEMENS",
    "CUMMINS INDIA": "CUMMINSIND",
    "THERMAX": "THERMAX",
    "KEI INDUSTRIES": "KEI",
    "POLYCAB": "POLYCAB",
    "FINOLEX CABLES": "FINCABLES",
    "MAHINDRA LIFESPACE": "MAHLIFE",
    "PRESTIGE ESTATES": "PRESTIGE",
    "GODREJ PROPERTIES": "GODREJPROP",
    "DLF": "DLF",
    "OBEROI REALTY": "OBEROIRLTY",
    "PHOENIX MILLS": "PHOENIXLTD",
    "BRIGADE ENTERPRISES": "BRIGADE",
}

_STOP_WORDS_RE = re.compile(
    r"\b(LIMITED|LTD|CO|COMPANY|CORP|CORPORATION|INDIA|INDIAN|OF|AND|THE|ENTERPRISES|ENTERPRISE|INDUSTRIES|INDUSTRY|TECHNOLOGIES|TECHNOLOGY|SOLUTIONS|SYSTEMS|SERVICES|HOLDINGS|GROUP|PRIVATE|PVT)\b"
)

_MASTER_NAME_TO_TICKER = {
    'AARTIPHARMALABS': 'AARTIPHARM',
    'ACUTAASCHEMICALS': 'ACUTAAS',
    'ADFFOODS': 'ADFFOODS',
    'AEROFLEXINDUSTRIES': 'AEROFLEX',
    'AETHERINDUSTRIES': 'AETHER',
    'AIAENGINEERING': 'AIAENG',
    'APLAPOLLOTUBES': 'APLAPOLLO',
    'APOLLOMICROSYSTEMS': 'APOLLO',
    'ARROWGREENTECH': 'ARROWGREEN',
    'ASTRAMICROWAVE': 'ASTRAMICRO',
    'ATHERENERGY': 'ATHERENERG',
    'AXISCADESTECHNOLOGIES': 'AXISCADES',
    'AZADENGINEERING': 'AZAD',
    'BALAMINES': 'BALAMINES',
    'BBOX': 'BBOX',
    'BELRISEINDUSTRIES': 'BELRISE',
    'CAMS': 'CAMS',
    'CENTUM': 'CENTUM',
    'CPPLUSADITYAINFOTECH': 'CPPLUS',
    'DATAPATTERNS': 'DATAPATTNS',
    'DEEPAKNTR': 'DEEPAKNTR',
    'DEEPINDUSTRIES': 'DEEPINDS',
    'E2ENETWORKS': 'E2E',
    'GNGELECTRONICS': 'EBGNG',
    'ESDSSOFTWARESOLUTION': 'ESDS',
    'FINEOTEXCHEMICAL': 'FCL',
    'FIEMINDUSTRIES': 'FIEMIND',
    'FREDUNPHARMACEUTICALS': 'FREDUN',
    'GOLDIAM': 'GOLDIAM',
    'GRAVITAINDIA': 'GRAVITA',
    'GROWW': 'GROWW',
    'GARDENREACHSHIPBUILDERS': 'GRSE',
    'GEVERNOVATDINDIA': 'GVT&D',
    'HBLENGINEERING': 'HBLENGINE',
    'HEGADVANCEDMATERIALS': 'HEGAM',
    'HONASACONSUMER': 'HONASA',
    'HIMADRISPECIALITYCHEMICAL': 'HSCL',
    'ICIL': 'ICIL',
    'VODAFONEIDEA': 'IDEA',
    'INTERNATIONALGEMOLOGICALINSTITUTE': 'IGIL',
    'INDHOTEL': 'INDHOTEL',
    'INDOMIMLTD': 'INDOMIM',
    'INOXGREEN': 'INOXGREEN',
    'LETRAVENUESTECHNOLOGYIXIGO': 'IXIGO',
    'IZMOLTD': 'IZMO',
    'KALYANKJIL': 'KALYANKJIL',
    'KANOHARELECTRICALS': 'KANOHAR',
    'KAYNESTECHNOLOGY': 'KAYNES',
    'KMEW': 'KMEW',
    'KRNHEATEXCHANGER': 'KRN',
    'KSHINTL': 'KSHINTL',
    'DRLALPATHLABS': 'LALPATHLAB',
    'LAURUSLABS': 'LAURUSLABS',
    'LENSKARTSOLUTIONS': 'LENSKART',
    'MACPOWERCNCMACHINES': 'MACPOWER',
    'MANINDS': 'MANINDS',
    'MANORAMA': 'MANORAMA',
    'MARINEELECTRICALSINDIA': 'MARINE',
    'MARKSANSPHARMA': 'MARKSANS',
    'MAXHEALTHCARE': 'MAXHEALTH',
    'MIDWESTLTDBE': 'MIDWESTLTD',
    'MOLBIODIAGNOSTICS': 'MOLBIO',
    'MTARTECHNOLOGIES': 'MTARTECH',
    'NEOGENCHEMICALS': 'NEOGEN',
    'NETWEBTECHNOLOGIES': 'NETWEB',
    'NATIONALSTOCKEXCHANGENSE': 'NSE',
    'PARAGMILKFOODS': 'PARAGMILK',
    'PARASDEFENCE': 'PARAS',
    'PEARLGLOBALINDUSTRIES': 'PGIL',
    'PRECISIONWIRES': 'PRECWIRE',
    'PREMIERENE': 'PREMIERENE',
    'PRICOLLTD': 'PRICOLLTD',
    'QUALITYPOWERELECTRICAL': 'QPOWER',
    'RATNAVEER': 'RATNAVEER',
    'RAMKRISHNAFORGINGS': 'RKFORGE',
    'ROSSELLTECHSYS': 'ROSSTECH',
    'RAGHAVPRODUCTIVITYENHANCERS': 'RPEL',
    'SANSERAENGINEERING': 'SANSERA',
    'SHIVALIKBIMETALCONTROLS': 'SBCL',
    'SEDEMACMECHATRONICS': 'SEDEMAC',
    'STANDARDGLASSLININGTECHNOLOGY': 'SETL',
    'SHAILY': 'SHAILY',
    'SHARDACROPCHEM': 'SHARDACROP',
    'SHILPAMED': 'SHILPAMED',
    'SHRIRAMFINANCE': 'SHRIRAMFIN',
    'SIGMAADVANCEDSYSTEMS': 'SIGMAADV',
    'SJSENTERPRISES': 'SJS',
    'SKYGOLDLTD': 'SKYGOLD',
    'SONABLWPRECISION': 'SONACOMS',
    'SSWL': 'SSWL',
    'STERLITETECHNOLOGIES': 'STLTECH',
    'SUDEEPPHARMA': 'SUDEEPPHRM',
    'SUPRIYALIFESCIENCE': 'SUPRIYA',
    'SYRMASGSTECHNOLOGY': 'SYRMA',
    'TANFACINDUSTRIES': 'TANFACIND',
    'TRANSFORMERSRECTIFIERS': 'TARIL',
    'TATAELXSI': 'TATAELXSI',
    'TDPOWERSYSTEMS': 'TDPOWERSYS',
    'TEMPSENSINSTRUMENTS': 'TEMPSENS',
    'TENNIND': 'TENNIND',
    'THYROCARETECHNOLOGIES': 'THYROCARE',
    'TIMETECHNO': 'TIMETECHNO',
    'TIPSMUSICLTD': 'TIPSMUSIC',
    'TONBO': 'TONBO',
    'UNIMECHAEROSPACE': 'UNIMECH',
    'UNOMINDA': 'UNOMINDA',
    'VIKRAMTHERMOINDIA': 'VIKRAMTH',
    'VISHNUCHEMICALS': 'VISHNU',
    'VATECHWABAG': 'WABAG',
    'WELSPUNCORP': 'WELCORP',
    'YATHARTH': 'YATHARTH',
    'ZENTECHNOLOGIES': 'ZENTEC',
    'ZYDUSLIFESCIENCES': 'ZYDUSLIFE',
}


def _canonical_mf_symbol(raw_sym):
    sym = _normalize_mf_ticker(raw_sym)
    if not sym:
        return ""
    if sym in _TICKER_ALIASES:
        return _TICKER_ALIASES[sym]
    stripped = _STOP_WORDS_RE.sub(" ", sym)
    stripped = re.sub(r"[^A-Z0-9&\-]+", " ", stripped).strip()
    stripped = re.sub(r"\s+", " ", stripped)
    if stripped in _TICKER_ALIASES:
        return _TICKER_ALIASES[stripped]
    compact = re.sub(r"[^A-Z0-9]+", "", stripped)
    if compact in _TICKER_ALIASES:
        return _TICKER_ALIASES[compact]
    if compact.startswith("MTAR"):
        return "MTARTECH"
    return _MASTER_NAME_TO_TICKER.get(compact) or compact or sym


def _sync_equity_holdings_master(profile, holdings_rows):
    """Upserts canonical ticker-to-name holdings into Supabase `equity_holdings_master`."""
    if not supabase_service.is_configured() or not holdings_rows:
        return {"status": "skipped", "count": 0}
    prof = _normalize_profile(profile)
    now_iso = supabase_service._now_ist_iso()
    payload = []
    seen = set()
    for h in holdings_rows:
        if not isinstance(h, dict):
            continue
        raw_t = str(h.get("ticker") or "").strip().upper()
        canon_t = _canonical_mf_symbol(raw_t or h.get("company") or h.get("company_name") or "")
        key = raw_t or canon_t
        if not key or key in seen:
            continue
        seen.add(key)
        comp = str(h.get("company") or h.get("company_name") or canon_t or raw_t).strip()
        aliases = sorted({x for x in (raw_t, canon_t, re.sub(r"[^A-Z0-9]+", "", comp.upper())) if x})
        payload.append({
            "profile": prof,
            "ticker": key,
            "canonical_ticker": canon_t or key,
            "company_name": comp,
            "aliases": aliases,
            "qty": float(h.get("qty") or h.get("quantity") or 0),
            "avg_price": float(h.get("avgPrice") or h.get("avg_price") or h.get("average_price") or 0),
            "current_val": float(h.get("currentVal") or h.get("current_val") or h.get("invested") or 0),
            "updated_at": now_iso,
        })
    if not payload:
        return {"status": "skipped", "count": 0}
    return _upsert_supabase_rows("equity_holdings_master", "profile,ticker", payload)


def _load_equity_holdings_master(profile):
    """Loads persisted rows from Supabase `equity_holdings_master` for a profile."""
    if not supabase_service.is_configured():
        return []
    prof = _normalize_profile(profile)
    headers = {
        "apikey": supabase_service.SUPABASE_KEY,
        "Authorization": f"Bearer {supabase_service.SUPABASE_KEY}",
    }
    try:
        r = requests.get(
            f"{supabase_service.SUPABASE_URL}/rest/v1/equity_holdings_master?profile=eq.{quote(prof)}&limit=2000",
            headers=headers,
            timeout=12,
        )
        if r.status_code == 200 and isinstance(r.json(), list):
            return r.json()
    except Exception as e:
        logger.debug(f"Could not load equity_holdings_master: {e}")
    return []


_MASTER_CANON_FIXUPS = {
    "NAM": "NAM-INDIA",
    "NAMINDIA": "NAM-INDIA",
    "GVTD": "GVT&D",
    "GEVERNOVATDINDIA": "GVT&D",
    "GEVERNOVATD": "GVT&D",
    "ZOMATO": "ETERNAL",
}


def _normalize_overlap_key(raw_val):
    canon = _canonical_mf_symbol(raw_val)
    if not canon:
        return ""
    compact = re.sub(r"[^A-Z0-9&]+", "", canon.upper())
    return _MASTER_CANON_FIXUPS.get(compact) or _MASTER_CANON_FIXUPS.get(canon.upper()) or canon.upper()


def _load_supabase_mf_constituents_map():
    """Loads all stored rows from Supabase `mf_constituents` and `mf_schemes`
    so `/api/mf/overlap` can compute overlap even when Kite MF holdings are empty
    or lack inline constituents.
    """
    schemes_by_isin = {}
    schemes_by_name = {}
    by_isin = {}
    by_name = {}

    if not supabase_service.is_configured():
        return schemes_by_isin, schemes_by_name, by_isin, by_name

    headers = {
        "apikey": supabase_service.SUPABASE_KEY,
        "Authorization": f"Bearer {supabase_service.SUPABASE_KEY}",
    }

    try:
        r_sch = requests.get(
            f"{supabase_service.SUPABASE_URL}/rest/v1/mf_schemes?limit=500",
            headers=headers,
            timeout=12,
        )
        if r_sch.status_code == 200 and isinstance(r_sch.json(), list):
            for row in r_sch.json():
                isin_k = str(row.get("isin") or "").strip().upper()
                name_k = str(row.get("fund_name") or "").strip().lower()
                if isin_k:
                    schemes_by_isin[isin_k] = row
                if name_k:
                    schemes_by_name[name_k] = row
    except Exception as e:
        logger.debug(f"Could not pre-load mf_schemes: {e}")

    loaded_constituents_count = 0
    try:
        r_c = requests.get(
            f"{supabase_service.SUPABASE_URL}/rest/v1/mf_constituents?select=*&limit=10000",
            headers=headers,
            timeout=15,
        )
        if r_c.status_code == 200 and isinstance(r_c.json(), list):
            for row in r_c.json():
                isin_k = str(row.get("isin") or "").strip().upper()
                name_k = str(row.get("scheme_name") or "").strip().lower()
                sym = _canonical_mf_symbol(row.get("ticker") or row.get("company"))
                try:
                    wt = float(row.get("weight_pct") or 0)
                except (TypeError, ValueError):
                    wt = 0.0
                if not sym or wt <= 0:
                    continue
                loaded_constituents_count += 1
                if isin_k:
                    by_isin.setdefault(isin_k, {})[sym] = wt
                if name_k:
                    by_name.setdefault(name_k, {})[sym] = wt
    except Exception as e:
        logger.debug(f"Could not pre-load mf_constituents: {e}")

    # Fallback: if mf_constituents is empty or unreadable, hydrate from mf_manual_holdings
    if loaded_constituents_count == 0:
        try:
            r_mh = requests.get(
                f"{supabase_service.SUPABASE_URL}/rest/v1/mf_manual_holdings?select=*&limit=10000",
                headers=headers,
                timeout=15,
            )
            if r_mh.status_code == 200 and isinstance(r_mh.json(), list):
                for row in r_mh.json():
                    isin_k = str(row.get("isin") or "").strip().upper()
                    name_k = str(row.get("fund_name") or "").strip().lower()
                    sym = _canonical_mf_symbol(row.get("ticker") or row.get("company"))
                    try:
                        wt = float(row.get("weight_pct") or 0)
                    except (TypeError, ValueError):
                        wt = 0.0
                    if not sym or wt <= 0:
                        continue
                    loaded_constituents_count += 1
                    if isin_k:
                        by_isin.setdefault(isin_k, {})[sym] = wt
                    if name_k:
                        by_name.setdefault(name_k, {})[sym] = wt
        except Exception as e:
            logger.debug(f"Could not hydrate from mf_manual_holdings: {e}")

    return schemes_by_isin, schemes_by_name, by_isin, by_name


@app.route("/api/mf/overlap", methods=["POST"])
def calculate_stock_mf_overlap():
    """Computes overlap between direct equity holdings and loaded MF holdings,
    automatically hydrating constituents & manual schemes from Supabase `mf_constituents`.
    """
    body = request.get_json(silent=True) or {}
    profile = _normalize_profile(body.get("profile") or request.args.get("profile") or "self")
    stocks = body.get("stocks", [])
    mf_holdings = body.get("mf_holdings") or []
    scheme_val_map = body.get("mf_values") or {}

    if stocks:
        _sync_equity_holdings_master(profile, stocks)
    master_rows = _load_equity_holdings_master(profile)

    schemes_by_isin, schemes_by_name, db_by_isin, db_by_name = _load_supabase_mf_constituents_map()

    # Build lookup of fund value by normalized name/ISIN from request + mf_values map
    req_val_by_key = {}
    if isinstance(scheme_val_map, dict):
        for vk, vv in scheme_val_map.items():
            try:
                fv = float(vv or 0)
            except (TypeError, ValueError):
                fv = 0.0
            if fv > 0:
                k_norm = re.sub(r"[^a-z0-9]+", " ", str(vk or "").strip().lower()).strip()
                if k_norm:
                    req_val_by_key[k_norm] = fv

    def _resolve_fund_value(mf, fund_name, isin_key):
        mf_units = float(mf.get("quantity") or mf.get("units") or 0)
        mf_nav = float(mf.get("last_price") or mf.get("nav") or mf.get("average_price") or 0)
        val = float(
            mf.get("current_value")
            or mf.get("market_value")
            or mf.get("invested_amount")
            or mf.get("invested")
            or (mf_units * mf_nav)
            or 0
        )
        if val > 0:
            return val
        for cand in (fund_name, isin_key, mf.get("scheme_name"), mf.get("fund_name")):
            c_norm = re.sub(r"[^a-z0-9]+", " ", str(cand or "").strip().lower()).strip()
            if not c_norm:
                continue
            if c_norm in req_val_by_key:
                return req_val_by_key[c_norm]
            for rk, rv in req_val_by_key.items():
                if len(rk) > 5 and (rk in c_norm or c_norm in rk):
                    return rv
        return 0.0

    # Build effective fund list: start with Kite/request MF holdings, and append any
    # manually stored Supabase schemes not already present.
    effective_funds = []
    seen_fund_keys = set()

    for mf in mf_holdings:
        if not isinstance(mf, dict):
            continue
        fund_name = (mf.get("fund") or mf.get("name") or mf.get("tradingsymbol") or "").strip()
        isin_key = str(mf.get("isin") or mf.get("tradingsymbol") or "").strip().upper()
        name_key = fund_name.lower()

        merged_const = {}
        if isin_key and isin_key in db_by_isin:
            for k_c, v_c in db_by_isin[isin_key].items():
                merged_const[_canonical_mf_symbol(k_c)] = v_c
        if name_key and name_key in db_by_name:
            for k_c, v_c in db_by_name[name_key].items():
                merged_const[_canonical_mf_symbol(k_c)] = v_c
        if not merged_const and fund_name:
            f_norm = re.sub(r"[^a-z0-9]+", " ", fund_name.lower()).strip()
            for dk, dv in db_by_name.items():
                dk_norm = re.sub(r"[^a-z0-9]+", " ", dk.lower()).strip()
                if dk_norm and (dk_norm in f_norm or f_norm in dk_norm):
                    for k_c, v_c in dv.items():
                        merged_const[_canonical_mf_symbol(k_c)] = v_c
                    break

        scheme_holdings = mf.get("holdings") or mf.get("constituents") or []
        if isinstance(scheme_holdings, list):
            for ch in scheme_holdings:
                ch_sym = _canonical_mf_symbol(ch.get("ticker") or ch.get("tradingsymbol") or ch.get("symbol") or ch.get("company") or "")
                if ch_sym:
                    try:
                        merged_const[ch_sym] = float(ch.get("weight_pct") or ch.get("weight") or 0)
                    except (TypeError, ValueError):
                        pass

        entry = dict(mf)
        entry["_constituents_map"] = merged_const
        entry["_resolved_value"] = _resolve_fund_value(mf, fund_name, isin_key)
        effective_funds.append(entry)
        if isin_key:
            seen_fund_keys.add(isin_key)
        if name_key:
            seen_fund_keys.add(name_key)

    # Include all manual Supabase funds so overlap works even without a Kite MF session
    all_manual_keys = set(db_by_isin.keys()) | set(schemes_by_isin.keys())
    for isin_k in sorted(all_manual_keys):
        sch = schemes_by_isin.get(isin_k) or {}
        f_name = (sch.get("fund_name") or isin_k).strip()
        n_key = f_name.lower()
        const_map = {}
        for k_c, v_c in (db_by_isin.get(isin_k) or db_by_name.get(n_key) or {}).items():
            const_map[_canonical_mf_symbol(k_c)] = v_c
        if isin_k in seen_fund_keys or n_key in seen_fund_keys:
            # Merge Supabase constituents into the already-present Kite fund entry if it had none
            for ef in effective_funds:
                ef_isin = str(ef.get("isin") or ef.get("tradingsymbol") or "").strip().upper()
                ef_name = str(ef.get("fund") or ef.get("name") or "").strip().lower()
                if (isin_k and ef_isin == isin_k) or (n_key and (ef_name == n_key or (len(n_key) > 6 and (n_key in ef_name or ef_name in n_key)))):
                    if not ef.get("_constituents_map") and const_map:
                        ef["_constituents_map"] = dict(const_map)
                    if not ef.get("_resolved_value"):
                        ef["_resolved_value"] = _resolve_fund_value(sch, f_name, isin_k)
                    break
            continue
        if any(n_key and (n_key in k or k in n_key) for k in seen_fund_keys if len(k) > 6):
            continue
        seen_fund_keys.add(isin_k)
        seen_fund_keys.add(n_key)
        effective_funds.append({
            "isin": isin_k,
            "fund": f_name,
            "source": "supabase_manual",
            "current_value": 0,
            "_resolved_value": _resolve_fund_value(sch, f_name, isin_k),
            "_constituents_map": const_map,
        })

    # Reverse index: canonical_symbol -> list of (fund_entry, weight_pct)
    # Deduplicate master_rows by m_canon (prefer latest updated_at) and avoid double-counting
    # request `stocks` payloads on top of rows already loaded from `equity_holdings_master`.
    fund_matches_by_stock = {}
    master_by_canon = {}
    for mrow in master_rows:
        m_canon = _normalize_overlap_key(mrow.get("canonical_ticker") or mrow.get("ticker") or mrow.get("company_name"))
        if not m_canon:
            continue
        prev = master_by_canon.get(m_canon)
        if prev is None or str(mrow.get("updated_at") or "") >= str(prev.get("updated_at") or ""):
            master_by_canon[m_canon] = mrow

    alias_to_canon = {}
    stock_meta = {}
    for m_canon, mrow in master_by_canon.items():
        m_val = float(mrow.get("current_val") or 0)
        m_qty = int(float(mrow.get("qty") or 0))
        stock_meta[m_canon] = {
            "ticker": m_canon,
            "company": mrow.get("company_name") or m_canon,
            "direct_qty": m_qty,
            "direct_value": round(m_val, 2),
        }
        for al in ([mrow.get("ticker"), mrow.get("canonical_ticker"), mrow.get("company_name")] + (mrow.get("aliases") or [])):
            a_canon = _normalize_overlap_key(al)
            if a_canon:
                alias_to_canon[a_canon] = m_canon

    # Only seed from request `stocks` if DB master had no row for that symbol
    for stock in stocks:
        sym = (stock.get("ticker") or "").strip().upper()
        clean_sym = _normalize_overlap_key(sym)
        if not clean_sym:
            continue
        clean_sym = alias_to_canon.get(clean_sym, clean_sym)
        if clean_sym not in stock_meta:
            direct_val = float(stock.get("currentVal") or stock.get("invested") or 0)
            direct_qty = int(stock.get("qty") or 0)
            stock_meta[clean_sym] = {
                "ticker": clean_sym,
                "company": stock.get("company") or clean_sym,
                "direct_qty": direct_qty,
                "direct_value": round(direct_val, 2),
            }

    total_direct_value = sum(v["direct_value"] for v in stock_meta.values())

    for mf in effective_funds:
        fund_name = (mf.get("fund") or mf.get("name") or mf.get("tradingsymbol") or "").strip()
        const_map = mf.get("_constituents_map") or {}
        mf_total_val = float(mf.get("_resolved_value") or 0)

        for sym_key, wt_val in const_map.items():
            raw_canon = _normalize_overlap_key(sym_key)
            canon_key = alias_to_canon.get(raw_canon, raw_canon)
            if not canon_key or canon_key not in stock_meta:
                continue
            try:
                wt_num = float(wt_val)
            except (TypeError, ValueError):
                continue
            if wt_num <= 0:
                continue
            indirect_val = round((wt_num / 100.0) * mf_total_val, 2) if mf_total_val > 0 else 0.0
            fund_matches_by_stock.setdefault(canon_key, []).append({
                "fund_name": fund_name,
                "weight_pct": round(wt_num, 2),
                "indirect_value": indirect_val,
                "source": mf.get("source") or "kite",
            })

    overlap_results = []
    total_indirect_value_all = 0.0

    for canon_key, meta in stock_meta.items():
        fund_matches = fund_matches_by_stock.get(canon_key) or []
        if not fund_matches:
            continue
        # Deduplicate same fund_name keeping highest weight
        dedup = {}
        for m in fund_matches:
            fn = m["fund_name"]
            if fn not in dedup or m["weight_pct"] > dedup[fn]["weight_pct"]:
                dedup[fn] = m
        final_matches = list(dedup.values())
        tot_ind = round(sum(m["indirect_value"] for m in final_matches), 2)
        total_indirect_value_all += tot_ind
        direct_val = meta["direct_value"]
        overlap_results.append({
            "ticker": meta["ticker"],
            "company": meta["company"],
            "direct_qty": meta["direct_qty"],
            "direct_value": direct_val,
            "funds_count": len(final_matches),
            "funds": final_matches,
            "total_indirect_value": tot_ind,
            "total_exposure": round(direct_val + tot_ind, 2),
        })

    overlap_results.sort(key=lambda x: x["total_exposure"], reverse=True)
    return jsonify({
        "status": "success",
        "overlapping_count": len(overlap_results),
        "total_overlapping_stocks": overlap_results,
        "total_direct_value": round(total_direct_value, 2),
        "total_indirect_value": round(total_indirect_value_all, 2),
        "active_funds_evaluated": len(effective_funds),
        "supabase_schemes_loaded": len(schemes_by_isin),
        "manual_holdings_rows_loaded": sum(len(v) for v in db_by_isin.values()),
        "constituent_schemes_indexed": len(db_by_isin),
        "scheme_name_maps_indexed": len(db_by_name),
        "stocks_evaluated": len(stock_meta),
        "mf_values_keys": len(req_val_by_key),
    })


@app.route("/api/supabase/snapshot", methods=["POST"])
def post_supabase_snapshot():
    """Receives parsed stock snapshot records, quarterly fundamentals, and audit metadata."""
    body = request.get_json(silent=True) or {}
    records = body.get("records", [])
    if not records and body.get("ticker"):
        records = [body]
    quarterly_records = body.get("quarterly_records", [])
    audit_updates = body.get("audit_metadata") or []

    daily_res = supabase_service.upsert_daily_snapshots(records) if records else {"status": "skipped", "count": 0}
    derived_meta_res = daily_res.pop("audit_metadata", None) if isinstance(daily_res, dict) else None
    quarterly_res = supabase_service.upsert_quarterly_fundamentals(quarterly_records) if quarterly_records else {"status": "skipped", "count": 0}
    if audit_updates:
        meta_res = supabase_service.upsert_stock_audit_metadata(audit_updates)
    elif isinstance(derived_meta_res, dict):
        meta_res = derived_meta_res
    else:
        meta_res = {"status": "skipped", "count": 0}

    ok = any(r.get("status") == "success" for r in (daily_res, quarterly_res, meta_res))
    err_status = daily_res.get("status") or quarterly_res.get("status") or meta_res.get("status") or "error"

    return jsonify({
        "status": "success" if ok else err_status,
        "daily_count": daily_res.get("count", 0),
        "quarterly_count": quarterly_res.get("count", 0),
        "metadata_count": meta_res.get("count", 0),
        "daily": daily_res,
        "quarterly": quarterly_res,
        "audit_metadata": meta_res
    })


@app.route("/api/supabase/snapshots/missing-fundamentals", methods=["POST"])
def post_missing_fundamentals():
    """Updates missing_fundamentals and audit timestamps in `stock_audit_metadata`."""
    body = request.get_json(silent=True) or {}
    updates = body.get("snapshots") or body.get("records") or []
    res = supabase_service.upsert_stock_audit_metadata(updates)
    return jsonify(res), (200 if res.get("status") in ("success", "skipped") else 500)


@app.route("/api/supabase/history/<symbol>", methods=["GET"])
def get_supabase_history(symbol):
    """Returns rolling daily stats for analysis and multi-week trend comparisons."""
    limit = int(request.args.get("limit", 90))
    history = supabase_service.get_stock_history(symbol, limit=limit)
    return jsonify({"status": "success", "symbol": symbol.upper(), "data": history})


@app.route("/api/supabase/analytics", methods=["GET"])
def get_supabase_analytics():
    """Returns aggregated daily snapshot history, quarterly fundamentals, and audit metadata."""
    snap_limit = int(request.args.get("snap_limit", 1200))
    q_limit = int(request.args.get("q_limit", 2000))
    meta_limit = int(request.args.get("meta_limit", 1200))
    snapshots = supabase_service.get_all_recent_snapshots(limit=snap_limit)
    quarters = supabase_service.get_all_quarterly_fundamentals(limit=q_limit)
    audit_metadata = supabase_service.get_stock_audit_metadata(limit=meta_limit)
    return jsonify({
        "status": "success",
        "snapshots": snapshots,
        "quarters": quarters,
        "audit_metadata": audit_metadata
    })


def _parse_alloc_pct(val):
    if val is None:
        return None
    s = str(val).strip().replace("%", "").strip()
    if not s:
        return None
    if s.startswith("<"):
        return 0.5
    m = re.search(r"[-+]?\d+(?:\.\d+)?", s)
    if not m:
        return None
    try:
        return round(float(m.group(0)), 2)
    except ValueError:
        return None


_COMPANY_TO_TICKER = {
    "MTAR TECHNOLOGIES LIMITED": "MTARTECH",
    "MTAR TECHNOLOGIES LTD": "MTARTECH",
    "MTAR TECH": "MTARTECH",
    "RELIANCE INDUSTRIES LIMITED": "RELIANCE",
    "NTPC LIMITED": "NTPC",
    "LARSEN & TOUBRO LIMITED": "LT",
    "BHARTI AIRTEL LIMITED": "BHARTIARTL",
    "BHARAT ELECTRONICS LIMITED": "BEL",
    "HDFC LIFE INSURANCE CO LIMITED": "HDFCLIFE",
    "OIL & NATURAL GAS CORPORATION LIMITED": "ONGC",
    "COAL INDIA LIMITED": "COALINDIA",
    "HINDUSTAN AERONAUTICS LIMITED": "HAL",
    "APOLLO HOSPITALS ENTERPRISE LIMITED": "APOLLOHOSP",
    "ULTRATECH CEMENT LIMITED": "ULTRACEMCO",
    "BHARAT PETROLEUM CORPORATION LIMITED": "BPCL",
    "KIRLOSKAR OIL ENGINES LIMITED": "KIRLOSENG",
    "SIEMENS LIMITED": "SIEMENS",
    "INOX INDIA LIMITED": "INOXINDIA",
    "ASIAN PAINTS LIMITED": "ASIANPAINT",
    "POWER GRID CORPORATION OF INDIA LIMITED": "POWERGRID",
    "MAX FINANCIAL SERVICES LIMITED": "MFSL",
    "KALPATARU PROJECTS INTERNATIONAL LIMITED": "KPIL",
    "SIEMENS ENERGY INDIA LIMITED": "SIEMENSENERGY",
    "MULTI COMMODITY EXCHANGE OF INDIA LIMITED": "MCX",
    "SOLAR INDUSTRIES INDIA LIMITED": "SOLARINDS",
    "JINDAL STEEL LIMITED": "JSL",
    "CARBORUNDUM UNIVERSAL LIMITED": "CARBORUNIV",
    "VOLTAS LIMITED": "VOLTAS",
    "SCHAEFFLER INDIA LIMITED": "SCHAEFFLER",
    "POLYCAB INDIA LIMITED": "POLYCAB",
    "ACME SOLAR HOLDINGS LIMITED": "ACMESOLAR",
    "KAJARIA CERAMICS LIMITED": "KAJARIACER",
    "SAMVARDHANA MOTHERSON INTERNATIONAL LIMITED": "MOTHERSON",
    "PB FINTECH LIMITED": "POLICYBZR",
    "NIPPON LIFE INDIA ASSET MANAGEMENT LIMITED": "NAM-INDIA",
    "CYIENT DLM LIMITED": "CYIENTDLM",
    "CANARA HSBC LIFE INSURANCE CO LIMITED": "CANHLIFE",
    "TECHNO ELECTRIC & ENGINEERING CO LIMITED": "TECHNOE",
    "PHOENIX MILLS LIMITED": "PHOENIXLTD",
    "AMBER ENTERPRISES INDIA LIMITED": "AMBER",
    "JSW STEEL LIMITED": "JSWSTEEL",
    "ATUL LIMITED": "ATUL",
    "KIRLOSKAR PNEUMATIC CO LIMITED": "KIRLPNU",
    "OBEROI REALTY LIMITED": "OBEROIRLTY",
    "AVALON TECHNOLOGIES LIMITED": "AVALON",
    "JUBILANT INGREVIA LIMITED": "JUBLINGREA",
    "RAINBOW CHILDRENS MEDICARE LIMITED": "RAINBOW",
    "BHARAT FORGE LIMITED": "BHARATFORG",
    "APOLLO TYRES LIMITED": "APOLLOTYRE",
    "TEGA INDUSTRIES LIMITED": "TEGA",
    "R R KABEL LIMITED": "RRKABEL",
    "CENTURY PLYBOARDS (INDIA) LIMITED": "CENTURYPLY",
    "POWER MECH PROJECTS LIMITED": "POWERMECH",
    "CG POWER AND INDUSTRIAL SOLUTIONS LIMITED": "CGPOWER",
    "AHLUWALIA CONTRACTS (INDIA) LIMITED": "AHLUCONT",
    "VOLTAMP TRANSFORMERS LIMITED": "VOLTAMP",
    "BANSAL WIRE INDUSTRIES LIMITED": "BANSALWIRE",
    "AMBUJA CEMENTS LIMITED": "AMBUJACEM",
    "IFGL REFRACTORIES LIMITED": "IFGLREFRAC",
    "KEC INTERNATIONAL LIMITED": "KEC",
    "TRIVENI ENGINEERING & INDUSTRIES LIMITED": "TRIVENI",
    "SKF INDIA LIMITED": "SKFINDIA",
    "JNK INDIA LIMITED": "JNKINDIA",
    "H G INFRA ENGINEERING LIMITED": "HGINFRA",
    "TRIVENI POWER TRANSMISSION LIMITED": "TRIVENIPT",
}


def _infer_ticker_from_company(company_name):
    upper = re.sub(r"\s+", " ", str(company_name or "").strip().upper())
    if upper in _COMPANY_TO_TICKER:
        return _COMPANY_TO_TICKER[upper]
    # Non-equity rows
    if upper in ("TREPS", "CASH MARGIN", "NET RECEIVABLES/PAYABLES") or upper.startswith("NIFTY "):
        return ""
    cleaned = re.sub(r"\b(LIMITED|LTD|CO|COMPANY|CORP|CORPORATION|INDIA|OF|AND)\b", "", upper)
    tokens = [t for t in re.findall(r"[A-Z0-9]+", cleaned) if len(t) > 1]
    return "".join(tokens[:2])[:15] if tokens else ""


def _parse_manual_mf_text(raw_text):
    sectors = []
    holdings = []
    mode = None
    for raw_line in str(raw_text or "").splitlines():
        line = raw_line.strip()
        if not line:
            continue
        low = line.lower()
        if low.startswith("sector") and "allocation" in low:
            mode = "sector"
            continue
        if low.startswith("company") and "allocation" in low:
            mode = "company"
            continue
        if mode is None:
            continue

        parts = re.split(r"\t+|\s{2,}", line)
        if len(parts) < 2:
            m = re.match(r"^(.+?)\s+(<\s*\d+(?:\.\d+)?%?|\d+(?:\.\d+)?%?)$", line)
            if m:
                parts = [m.group(1), m.group(2)]
        if len(parts) < 2:
            continue
        name = parts[0].strip()
        pct_raw = parts[1].strip()
        pct_val = _parse_alloc_pct(pct_raw)
        if pct_val is None:
            continue
        is_lt_1 = pct_raw.startswith("<")
        if mode == "sector":
            sectors.append({
                "sector": name,
                "weight_pct": pct_val,
                "is_less_than_1pct": is_lt_1,
                "raw_allocation": pct_raw,
            })
        else:
            ticker = _infer_ticker_from_company(name)
            holdings.append({
                "company": name,
                "ticker": ticker,
                "weight_pct": pct_val,
                "is_less_than_1pct": is_lt_1,
                "raw_allocation": pct_raw,
            })
    return sectors, holdings


def _upsert_supabase_rows(table_name, conflict_cols, rows):
    if not supabase_service.is_configured() or not rows:
        return {"status": "skipped", "count": 0, "reason": "supabase_not_configured"}
    headers = supabase_service._get_headers()
    url = f"{supabase_service.SUPABASE_URL}/rest/v1/{table_name}?on_conflict={conflict_cols}"
    try:
        resp = requests.post(url, headers=headers, json=rows, timeout=15)
        if resp.status_code in (200, 201, 204):
            return {"status": "success", "count": len(rows)}
        return {"status": "error", "code": resp.status_code, "error": resp.text[:250]}
    except Exception as e:
        return {"status": "error", "error": str(e)}


@app.route("/api/mf/manual-import", methods=["POST"])
def import_manual_mf_allocations():
    """Parses and stores manually pasted MF sector & stock allocations in Supabase."""
    body = request.get_json(silent=True) or {}
    fund_name = (body.get("fund_name") or body.get("fund") or "").strip()
    isin = (body.get("isin") or fund_name or "").strip().upper()
    as_of_date = (body.get("as_of_date") or datetime.now(supabase_service.IST_TZ).strftime("%Y-%m-%d")).strip()
    raw_text = body.get("raw_text") or ""

    sectors = body.get("sectors")
    holdings = body.get("holdings")
    if raw_text and (sectors is None or holdings is None):
        parsed_sec, parsed_hold = _parse_manual_mf_text(raw_text)
        if sectors is None:
            sectors = parsed_sec
        if holdings is None:
            holdings = parsed_hold

    if not fund_name:
        first_line = next((ln.strip() for ln in str(raw_text).splitlines() if ln.strip() and "allocation" not in ln.lower()), "")
        fund_name = first_line or "Manual Fund"
        isin = isin or re.sub(r"[^A-Z0-9]+", "_", fund_name.upper()).strip("_")

    now_iso = supabase_service._now_ist_iso()

    scheme_row = [{
        "isin": isin,
        "fund_name": fund_name,
        "as_of_date": as_of_date,
        "sector_count": len(sectors or []),
        "holding_count": len(holdings or []),
        "updated_at": now_iso,
    }]
    scheme_res = _upsert_supabase_rows("mf_schemes", "isin", scheme_row)

    sec_rows = []
    for s in (sectors or []):
        sec_name = str(s.get("sector") or "").strip()
        pct = _parse_alloc_pct(s.get("weight_pct") if s.get("weight_pct") is not None else s.get("raw_allocation"))
        if not sec_name or pct is None:
            continue
        sec_rows.append({
            "isin": isin,
            "fund_name": fund_name,
            "as_of_date": as_of_date,
            "sector": sec_name,
            "weight_pct": pct,
            "is_less_than_1pct": bool(s.get("is_less_than_1pct") or str(s.get("raw_allocation") or "").strip().startswith("<")),
            "updated_at": now_iso,
        })
    sec_res = _upsert_supabase_rows("mf_sector_allocations", "isin,as_of_date,sector", sec_rows)

    hold_rows = []
    const_rows = []
    seen_hold = set()
    for h in (holdings or []):
        comp = str(h.get("company") or "").strip()
        pct = _parse_alloc_pct(h.get("weight_pct") if h.get("weight_pct") is not None else h.get("raw_allocation"))
        if not comp or pct is None:
            continue
        ticker = _normalize_mf_ticker(h.get("ticker") or _infer_ticker_from_company(comp))
        key_name = ticker or comp.upper()
        if key_name in seen_hold:
            continue
        seen_hold.add(key_name)
        is_lt_1 = bool(h.get("is_less_than_1pct") or str(h.get("raw_allocation") or "").strip().startswith("<"))
        hold_rows.append({
            "isin": isin,
            "fund_name": fund_name,
            "as_of_date": as_of_date,
            "company": comp,
            "ticker": ticker or None,
            "weight_pct": pct,
            "is_less_than_1pct": is_lt_1,
            "updated_at": now_iso,
        })
        if ticker:
            const_rows.append({
                "isin": isin,
                "scheme_name": fund_name,
                "ticker": ticker,
                "company": comp,
                "weight_pct": pct,
                "disclosure_period": as_of_date[:7],
                "source_note": f"manual_import ({as_of_date})",
                "updated_at": now_iso,
            })

    hold_res = _upsert_supabase_rows("mf_manual_holdings", "isin,as_of_date,company", hold_rows)
    const_res = _upsert_supabase_rows("mf_constituents", "isin,ticker", const_rows)

    return jsonify({
        "status": "success",
        "fund_name": fund_name,
        "isin": isin,
        "as_of_date": as_of_date,
        "parsed_sectors": len(sec_rows),
        "parsed_holdings": len(hold_rows),
        "mapped_equity_tickers": len(const_rows),
        "supabase": {
            "mf_schemes": scheme_res,
            "mf_sector_allocations": sec_res,
            "mf_manual_holdings": hold_res,
            "mf_constituents": const_res,
        },
    })


@app.route("/api/mf/manual-allocations", methods=["GET"])
def get_manual_mf_allocations():
    """Returns stored manual MF schemes, sector allocations, and stock holdings from Supabase."""
    if not supabase_service.is_configured():
        return jsonify({"status": "error", "error": "Supabase not configured"}), 400
    headers = {
        "apikey": supabase_service.SUPABASE_KEY,
        "Authorization": f"Bearer {supabase_service.SUPABASE_KEY}",
    }
    isin = (request.args.get("isin") or "").strip().upper()
    flt = f"&isin=eq.{quote(isin)}" if isin else ""

    def _get(tbl, order):
        try:
            r = requests.get(f"{supabase_service.SUPABASE_URL}/rest/v1/{tbl}?order={order}{flt}&limit=1000", headers=headers, timeout=12)
            return r.json() if r.status_code == 200 else []
        except Exception:
            return []

    return jsonify({
        "status": "success",
        "schemes": _get("mf_schemes", "updated_at.desc"),
        "sectors": _get("mf_sector_allocations", "weight_pct.desc"),
        "holdings": _get("mf_manual_holdings", "weight_pct.desc"),
    })


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    app.run(host="0.0.0.0", port=port)
