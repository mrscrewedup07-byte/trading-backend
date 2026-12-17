"""
BharatTrade Market-Data Backend (FastAPI + Upstox V3 + yfinance + complete.json).

Endpoints
  GET  /                        health + market session timer summary
  GET  /api/health              universe/master counts, missing symbols, timer state
  GET  /api/me                  authenticated Supabase user profile (Bearer JWT)
  GET  /api/market/status       detailed IST 09:15-15:30 timer & countdowns
  GET  /api/symbols             enriched instrument list (EQ, ETF, INDEX, FX, etc.)
  GET  /api/master/search       search complete.json by symbol, name, ISIN, or segment
  GET  /api/options/expiries    available expiries for an underlying (e.g. NIFTY, SENSEX)
  GET  /api/options/chain       option strikes (CE/PE) + instrument_key + lot_size
  GET  /api/ticks               latest quote for every instrument
  GET  /api/upstox/ltp          Upstox V3 LTP quotes (?symbols=... or ?instrument_keys=...)
  GET  /api/upstox/ohlc         Upstox V3 OHLC quotes (?symbols=... or ?instrument_keys=...&interval=1d)
  GET  /api/upstox/quotes       Upstox V3 Full Market Quotes (?symbols=... or ?instrument_keys=...)
  GET  /api/candles             OHLCV history (?symbol=NIFTY 50&interval=5m&source=auto|upstox|yf)
  WS   /ws/ticks                pushes ticks + market timer state after every refresh
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime, time as dt_time, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote
from zoneinfo import ZoneInfo

import httpx
import pandas as pd
import yfinance as yf
from fastapi import Depends, FastAPI, HTTPException, Query, WebSocket
from fastapi.middleware.cors import CORSMiddleware

from auth_supabase import require_user

IST = ZoneInfo("Asia/Kolkata")

# Market hours in IST
PRE_OPEN_START = dt_time(9, 0)
MARKET_OPEN = dt_time(9, 15)
MARKET_CLOSE = dt_time(15, 30)
POST_CLOSE_END = dt_time(16, 0)

# Polling intervals (seconds)
QUOTE_INTERVAL_OPEN = float(os.getenv("QUOTE_INTERVAL_OPEN", os.getenv("QUOTE_INTERVAL", "15")))
QUOTE_INTERVAL_CLOSED = float(os.getenv("QUOTE_INTERVAL_CLOSED", "300"))
DAILY_INTERVAL = int(os.getenv("DAILY_INTERVAL", str(15 * 60)))
CHUNK = int(os.getenv("YF_CHUNK", "50"))
UPSTOX_BATCH_SIZE = int(os.getenv("UPSTOX_BATCH_SIZE", "100"))  # Upstox V3 supports up to 500

COMPLETE_JSON_PATH = os.getenv("COMPLETE_JSON_PATH", "complete.json")
UPSTOX_ACCESS_TOKEN = os.getenv("UPSTOX_ACCESS_TOKEN", "").strip()
UPSTOX_BASE_URL = "https://api.upstox.com"

# Comma-separated YYYY-MM-DD holiday dates in IST, e.g. "2026-12-25,2027-01-26"
MARKET_HOLIDAYS: set[str] = {
    d.strip() for d in os.getenv("MARKET_HOLIDAYS", "").split(",") if d.strip()
}

# --------------------------------------------------------------------------
# Instrument universe (preserved from main_4.py)
# (app symbol, yahoo ticker(s) separated by '|' = fallbacks, name, kind, exchange, F&O?)
# --------------------------------------------------------------------------
INDICES: list[tuple[str, str, str, str, str, bool]] = [
    ("NIFTY 50", "^NSEI", "Nifty 50", "INDEX", "NSE", True),
    ("BANKNIFTY", "^NSEBANK", "Nifty Bank", "INDEX", "NSE", True),
    ("FINNIFTY", "NIFTY_FIN_SERVICE.NS|^CNXFIN", "Nifty Financial Services", "INDEX", "NSE", True),
    ("MIDCPNIFTY", "NIFTY_MID_SELECT.NS|^NSEMDCP50", "Nifty Midcap Select", "INDEX", "NSE", True),
    ("SENSEX", "^BSESN", "BSE Sensex", "INDEX", "BSE", True),
    ("INDIA VIX", "^INDIAVIX", "India VIX", "INDEX", "NSE", False),
    ("NIFTY NEXT 50", "^NSMIDCP", "Nifty Next 50", "INDEX", "NSE", False),
    ("NIFTY MIDCAP 100", "^CNXMIDCAP", "Nifty Midcap 100", "INDEX", "NSE", False),
    ("NIFTY SMALLCAP 100", "^CNXSC", "Nifty Smallcap 100", "INDEX", "NSE", False),
    ("NIFTY IT", "^CNXIT", "Nifty IT", "INDEX", "NSE", False),
    ("NIFTY AUTO", "^CNXAUTO", "Nifty Auto", "INDEX", "NSE", False),
    ("NIFTY PHARMA", "^CNXPHARMA", "Nifty Pharma", "INDEX", "NSE", False),
    ("NIFTY FMCG", "^CNXFMCG", "Nifty FMCG", "INDEX", "NSE", False),
    ("NIFTY METAL", "^CNXMETAL", "Nifty Metal", "INDEX", "NSE", False),
    ("NIFTY ENERGY", "^CNXENERGY", "Nifty Energy", "INDEX", "NSE", False),
    ("NIFTY REALTY", "^CNXREALTY", "Nifty Realty", "INDEX", "NSE", False),
    ("NIFTY INFRA", "^CNXINFRA", "Nifty Infrastructure", "INDEX", "NSE", False),
    ("NIFTY PSU BANK", "^CNXPSUBANK", "Nifty PSU Bank", "INDEX", "NSE", False),
]

ETFS: list[tuple[str, str]] = [
    ("NIFTYBEES", "Nippon Nifty 50 BeES"),
    ("BANKBEES", "Nippon Bank BeES"),
    ("JUNIORBEES", "Nippon Nifty Next 50 BeES"),
    ("ITBEES", "Nippon IT BeES"),
    ("PSUBNKBEES", "Nippon PSU Bank BeES"),
    ("MID150BEES", "Nippon Midcap 150 BeES"),
    ("GOLDBEES", "Nippon Gold BeES"),
    ("SILVERBEES", "Nippon Silver BeES"),
    ("HNGSNGBEES", "Nippon Hang Seng BeES"),
    ("MON100", "Motilal Nasdaq 100 ETF"),
    ("MAFANG", "Mirae FANG+ ETF"),
    ("CPSEETF", "CPSE ETF"),
]

FX: list[tuple[str, str, str]] = [
    ("USDINR", "USDINR=X", "US Dollar / Indian Rupee"),
    ("EURINR", "EURINR=X", "Euro / Indian Rupee"),
    ("GBPINR", "GBPINR=X", "British Pound / Indian Rupee"),
    ("JPYINR", "JPYINR=X", "Japanese Yen / Indian Rupee"),
]

NIFTY50: list[tuple[str, str]] = [
    ("ADANIENT", "Adani Enterprises"), ("ADANIPORTS", "Adani Ports & SEZ"),
    ("APOLLOHOSP", "Apollo Hospitals"), ("ASIANPAINT", "Asian Paints"),
    ("AXISBANK", "Axis Bank"), ("BAJAJ-AUTO", "Bajaj Auto"),
    ("BAJFINANCE", "Bajaj Finance"), ("BAJAJFINSV", "Bajaj Finserv"),
    ("BEL", "Bharat Electronics"), ("BHARTIARTL", "Bharti Airtel"),
    ("CIPLA", "Cipla"), ("COALINDIA", "Coal India"),
    ("DRREDDY", "Dr. Reddy's Laboratories"), ("EICHERMOT", "Eicher Motors"),
    ("ETERNAL", "Eternal (Zomato)"), ("GRASIM", "Grasim Industries"),
    ("HCLTECH", "HCL Technologies"), ("HDFCBANK", "HDFC Bank"),
    ("HDFCLIFE", "HDFC Life Insurance"), ("HEROMOTOCO", "Hero MotoCorp"),
    ("HINDALCO", "Hindalco Industries"), ("HINDUNILVR", "Hindustan Unilever"),
    ("ICICIBANK", "ICICI Bank"), ("INDUSINDBK", "IndusInd Bank"),
    ("INFY", "Infosys"), ("INDIGO", "InterGlobe Aviation (IndiGo)"),
    ("ITC", "ITC"), ("JIOFIN", "Jio Financial Services"),
    ("JSWSTEEL", "JSW Steel"), ("KOTAKBANK", "Kotak Mahindra Bank"),
    ("LT", "Larsen & Toubro"), ("M&M", "Mahindra & Mahindra"),
    ("MARUTI", "Maruti Suzuki"), ("MAXHEALTH", "Max Healthcare"),
    ("NESTLEIND", "Nestle India"), ("NTPC", "NTPC"),
    ("ONGC", "Oil & Natural Gas Corp"), ("POWERGRID", "Power Grid Corp"),
    ("RELIANCE", "Reliance Industries"), ("SBILIFE", "SBI Life Insurance"),
    ("SBIN", "State Bank of India"), ("SHRIRAMFIN", "Shriram Finance"),
    ("SUNPHARMA", "Sun Pharmaceutical"), ("TATACONSUM", "Tata Consumer Products"),
    ("TMPV", "Tata Motors Passenger Vehicles"), ("TATASTEEL", "Tata Steel"),
    ("TCS", "Tata Consultancy Services"), ("TECHM", "Tech Mahindra"),
    ("TITAN", "Titan Company"), ("TRENT", "Trent"),
    ("ULTRACEMCO", "UltraTech Cement"), ("WIPRO", "Wipro"),
]

OTHER_STOCKS: list[tuple[str, str]] = [
    ("TMCV", "Tata Motors Commercial Vehicles"), ("ABB", "ABB India"),
    ("ADANIENSOL", "Adani Energy Solutions"), ("ADANIGREEN", "Adani Green Energy"),
    ("ADANIPOWER", "Adani Power"), ("ATGL", "Adani Total Gas"),
    ("AMBUJACEM", "Ambuja Cements"), ("BAJAJHLDNG", "Bajaj Holdings"),
    ("BANKBARODA", "Bank of Baroda"), ("BERGEPAINT", "Berger Paints"),
    ("BOSCHLTD", "Bosch"), ("CANBK", "Canara Bank"),
    ("CHOLAFIN", "Cholamandalam Investment"), ("COLPAL", "Colgate-Palmolive India"),
    ("DLF", "DLF"), ("DABUR", "Dabur India"),
    ("DIVISLAB", "Divi's Laboratories"), ("DMART", "Avenue Supermarts (DMart)"),
    ("GAIL", "GAIL (India)"), ("GODREJCP", "Godrej Consumer Products"),
    ("HAL", "Hindustan Aeronautics"), ("HAVELLS", "Havells India"),
    ("HINDPETRO", "Hindustan Petroleum"), ("ICICIGI", "ICICI Lombard"),
    ("ICICIPRULI", "ICICI Prudential Life"), ("INDHOTEL", "Indian Hotels"),
    ("IOC", "Indian Oil Corp"), ("IRCTC", "IRCTC"),
    ("IRFC", "Indian Railway Finance Corp"), ("JINDALSTEL", "Jindal Steel & Power"),
    ("JSWENERGY", "JSW Energy"), ("LICI", "Life Insurance Corp"),
    ("LODHA", "Macrotech Developers (Lodha)"), ("LTIM", "LTIMindtree"),
    ("MARICO", "Marico"), ("MOTHERSON", "Samvardhana Motherson"),
    ("NAUKRI", "Info Edge (Naukri)"), ("NHPC", "NHPC"),
    ("OBEROIRLTY", "Oberoi Realty"), ("OFSS", "Oracle Financial Services"),
    ("PFC", "Power Finance Corp"), ("PIDILITIND", "Pidilite Industries"),
    ("PNB", "Punjab National Bank"), ("POLYCAB", "Polycab India"),
    ("RECLTD", "REC Ltd"), ("SHREECEM", "Shree Cement"),
    ("SIEMENS", "Siemens"), ("SRF", "SRF"),
    ("TATAPOWER", "Tata Power"), ("TORNTPHARM", "Torrent Pharmaceuticals"),
    ("TVSMOTOR", "TVS Motor"), ("UNIONBANK", "Union Bank of India"),
    ("UNITDSPR", "United Spirits"), ("VBL", "Varun Beverages"),
    ("VEDL", "Vedanta"), ("ZYDUSLIFE", "Zydus Lifesciences"),
    ("AUBANK", "AU Small Finance Bank"), ("BANDHANBNK", "Bandhan Bank"),
    ("BHEL", "Bharat Heavy Electricals"), ("BIOCON", "Biocon"),
    ("CGPOWER", "CG Power & Industrial"), ("COFORGE", "Coforge"),
    ("CONCOR", "Container Corp of India"), ("CUMMINSIND", "Cummins India"),
    ("DIXON", "Dixon Technologies"), ("ESCORTS", "Escorts Kubota"),
    ("FEDERALBNK", "Federal Bank"), ("GMRAIRPORT", "GMR Airports"),
    ("GLENMARK", "Glenmark Pharmaceuticals"), ("IDFCFIRSTB", "IDFC First Bank"),
    ("IGL", "Indraprastha Gas"), ("INDUSTOWER", "Indus Towers"),
    ("JUBLFOOD", "Jubilant FoodWorks"), ("KPITTECH", "KPIT Technologies"),
    ("LAURUSLABS", "Laurus Labs"), ("LUPIN", "Lupin"),
    ("MANKIND", "Mankind Pharma"), ("MAZDOCK", "Mazagon Dock"),
    ("MPHASIS", "Mphasis"), ("MRF", "MRF"),
    ("MUTHOOTFIN", "Muthoot Finance"), ("NMDC", "NMDC"),
    ("OIL", "Oil India"), ("PAGEIND", "Page Industries"),
    ("PERSISTENT", "Persistent Systems"), ("PETRONET", "Petronet LNG"),
    ("PIIND", "PI Industries"), ("PRESTIGE", "Prestige Estates"),
    ("SAIL", "Steel Authority of India"), ("SOLARINDS", "Solar Industries"),
    ("SUPREMEIND", "Supreme Industries"), ("SUZLON", "Suzlon Energy"),
    ("SYNGENE", "Syngene International"), ("TATAELXSI", "Tata Elxsi"),
    ("TATACOMM", "Tata Communications"), ("TIINDIA", "Tube Investments of India"),
    ("UPL", "UPL"), ("YESBANK", "Yes Bank"),
    ("ABCAPITAL", "Aditya Birla Capital"), ("ABFRL", "Aditya Birla Fashion"),
    ("ALKEM", "Alkem Laboratories"), ("APLAPOLLO", "APL Apollo Tubes"),
    ("ASHOKLEY", "Ashok Leyland"), ("ASTRAL", "Astral"),
    ("AUROPHARMA", "Aurobindo Pharma"), ("BALKRISIND", "Balkrishna Industries"),
    ("BANKINDIA", "Bank of India"), ("BHARATFORG", "Bharat Forge"),
    ("BDL", "Bharat Dynamics"), ("CROMPTON", "Crompton Greaves Consumer"),
    ("DEEPAKNTR", "Deepak Nitrite"), ("DELHIVERY", "Delhivery"),
    ("FORTIS", "Fortis Healthcare"), ("GODREJPROP", "Godrej Properties"),
    ("HDFCAMC", "HDFC Asset Management"), ("HFCL", "HFCL"),
    ("IDEA", "Vodafone Idea"), ("IEX", "Indian Energy Exchange"),
    ("INDIANB", "Indian Bank"), ("IREDA", "IREDA"),
    ("JKCEMENT", "JK Cement"), ("KALYANKJIL", "Kalyan Jewellers"),
    ("KEI", "KEI Industries"), ("LICHSGFIN", "LIC Housing Finance"),
    ("M&MFIN", "Mahindra & Mahindra Financial"), ("MANAPPURAM", "Manappuram Finance"),
    ("MCX", "Multi Commodity Exchange"), ("NATIONALUM", "National Aluminium"),
    ("PAYTM", "One 97 Communications (Paytm)"), ("PHOENIXLTD", "Phoenix Mills"),
    ("POLICYBZR", "PB Fintech (Policybazaar)"), ("POWERINDIA", "Hitachi Energy India"),
    ("RVNL", "Rail Vikas Nigam"), ("SBICARD", "SBI Cards"),
    ("SONACOMS", "Sona BLW Precision"), ("TORNTPOWER", "Torrent Power"),
    ("UNOMINDA", "UNO Minda"), ("VOLTAS", "Voltas"),
    ("WAAREEENER", "Waaree Energies"), ("SWIGGY", "Swiggy"),
    ("HYUNDAI", "Hyundai Motor India"), ("NYKAA", "FSN E-Commerce (Nykaa)"),
    ("LENSKART", "Lenskart Solutions"), ("PREMIERENE", "Premier Energies"),
    ("360ONE", "360 ONE WAM"), ("ANGELONE", "Angel One"),
    ("BSE", "BSE Ltd"), ("CDSL", "CDSL"),
    ("KAYNES", "Kaynes Technology"), ("NAM-INDIA", "Nippon Life India AM"),
    ("OLAELEC", "Ola Electric"), ("RBLBANK", "RBL Bank"),
    ("SJVN", "SJVN"), ("TATATECH", "Tata Technologies"),
    ("ZEEL", "Zee Entertainment"), ("EXIDEIND", "Exide Industries"),
    ("AMBER", "Amber Enterprises"), ("BLUESTARCO", "Blue Star"),
]

# Index name aliases in complete.json (e.g. NIFTY 50 -> Nifty 50 / NIFTY)
INDEX_KEY_HINTS: dict[str, list[str]] = {
    "NIFTY 50": ["NSE_INDEX|Nifty 50", "NSE_INDEX|NIFTY 50"],
    "BANKNIFTY": ["NSE_INDEX|Nifty Bank", "NSE_INDEX|NIFTY BANK"],
    "FINNIFTY": ["NSE_INDEX|Nifty Fin Service", "NSE_INDEX|FINNIFTY"],
    "MIDCPNIFTY": ["NSE_INDEX|NIFTY MID SELECT", "NSE_INDEX|MIDCPNIFTY"],
    "SENSEX": ["BSE_INDEX|SENSEX"],
    "INDIA VIX": ["NSE_INDEX|India VIX", "NSE_INDEX|INDIA VIX"],
}

# --------------------------------------------------------------------------
# complete.json Master Loader & Option Chain Index
# --------------------------------------------------------------------------
MASTER_BY_KEY: dict[str, dict[str, Any]] = {}
MASTER_BY_SYMBOL: dict[str, list[dict[str, Any]]] = {}
OPTIONS_BY_UNDERLYING: dict[str, list[dict[str, Any]]] = {}
MUTUAL_FUNDS: list[dict[str, Any]] = []


def _format_expiry_ms(exp: Any) -> str | None:
    if exp is None:
        return None
    try:
        ms = int(exp)
        if ms <= 0:
            return None
        return datetime.fromtimestamp(ms / 1000, tz=IST).strftime("%Y-%m-%d")
    except Exception:
        return None


def load_complete_master(path_or_url: str = COMPLETE_JSON_PATH) -> int:
    """Load complete.json and index instruments, option contracts, and any MF entries."""
    MASTER_BY_KEY.clear()
    MASTER_BY_SYMBOL.clear()
    OPTIONS_BY_UNDERLYING.clear()
    MUTUAL_FUNDS.clear()

    raw_rows: list[dict[str, Any]] = []
    try:
        if path_or_url.startswith(("http://", "https://")):
            with httpx.Client(timeout=30.0) as client:
                resp = client.get(path_or_url)
                resp.raise_for_status()
                parsed = resp.json()
        else:
            p = Path(path_or_url)
            if not p.exists():
                print(f"[master] {path_or_url} not found; continuing with built-in universe")
                return 0
            parsed = json.loads(p.read_text(encoding="utf-8"))

        if isinstance(parsed, list):
            raw_rows = [r for r in parsed if isinstance(r, dict)]
        elif isinstance(parsed, dict) and isinstance(parsed.get("data"), list):
            raw_rows = [r for r in parsed["data"] if isinstance(r, dict)]
    except Exception as exc:
        print(f"[master] failed to load {path_or_url}: {exc}")
        return 0

    for row in raw_rows:
        ikey = str(row.get("instrument_key") or "").strip()
        sym = str(row.get("trading_symbol") or "").strip().upper()
        seg = str(row.get("segment") or "").strip().upper()
        itype = str(row.get("instrument_type") or "").strip().upper()

        enriched = {
            **row,
            "expiry_date": _format_expiry_ms(row.get("expiry")),
        }

        if ikey:
            MASTER_BY_KEY[ikey] = enriched
        if sym:
            MASTER_BY_SYMBOL.setdefault(sym, []).append(enriched)

        # Option contracts: CE / PE in F&O / commodity / currency segments
        if itype in {"CE", "PE"}:
            underlying = str(
                row.get("underlying_symbol")
                or sym.split(" ")[0]
                or ""
            ).strip().upper()
            if underlying:
                OPTIONS_BY_UNDERLYING.setdefault(underlying, []).append(enriched)

        # Optional mutual fund rows if present in master
        if "MF" in seg or itype in {"MF", "MUTUAL_FUND"}:
            MUTUAL_FUNDS.append(enriched)

    print(
        f"[master] loaded {len(MASTER_BY_KEY)} keys, "
        f"{sum(len(v) for v in OPTIONS_BY_UNDERLYING.values())} option contracts, "
        f"{len(MUTUAL_FUNDS)} MF records"
    )
    return len(MASTER_BY_KEY)


def _find_upstox_key_for_universe(sym: str, kind: str, exch: str) -> str | None:
    """Resolve the best matching Upstox instrument_key for an app universe symbol."""
    for hint in INDEX_KEY_HINTS.get(sym, []):
        if hint in MASTER_BY_KEY:
            return hint

    candidates = MASTER_BY_SYMBOL.get(sym.upper(), [])
    if not candidates:
        return None

    preferred_segments = {
        ("INDEX", "NSE"): ["NSE_INDEX"],
        ("INDEX", "BSE"): ["BSE_INDEX"],
        ("ETF", "NSE"): ["NSE_EQ", "BSE_EQ"],
        ("EQ", "NSE"): ["NSE_EQ", "BSE_EQ"],
        ("FX", "FX"): ["NCD_FO", "BCD_FO"],
    }.get((kind, exch), ["NSE_EQ", "BSE_EQ", "NSE_INDEX", "BSE_INDEX"])

    for seg in preferred_segments:
        for c in candidates:
            if str(c.get("segment", "")).upper() == seg and str(c.get("instrument_type", "")).upper() not in {"CE", "PE", "FUT"}:
                return c.get("instrument_key")

    return candidates[0].get("instrument_key")


def _build_universe() -> dict[str, dict[str, Any]]:
    uni: dict[str, dict[str, Any]] = {}

    def add(sym: str, yf_sym: str, name: str, kind: str, exch: str, fno: bool) -> None:
        key = sym.upper()
        if key in uni:
            return
        ukey = _find_upstox_key_for_universe(key, kind, exch)
        m_row = MASTER_BY_KEY.get(ukey, {}) if ukey else {}
        uni[key] = {
            "symbol": key,
            "yf": yf_sym,
            "name": m_row.get("name") or name,
            "kind": kind,
            "exch": exch,
            "fno": fno,
            "instrument_key": ukey,
            "isin": m_row.get("isin"),
            "lot_size": m_row.get("lot_size"),
            "tick_size": m_row.get("tick_size"),
            "freeze_quantity": m_row.get("freeze_quantity"),
        }

    for s, y, n, k, e, f in INDICES:
        add(s, y, n, k, e, f)
    for s, n in ETFS:
        add(s, f"{s}.NS", n, "ETF", "NSE", False)
    for s, y, n in FX:
        add(s, y, n, "FX", "FX", False)
    for s, n in NIFTY50:
        add(s, f"{s}.NS", n, "EQ", "NSE", True)
    for s, n in OTHER_STOCKS:
        add(s, f"{s}.NS", n, "EQ", "NSE", False)
    return uni


load_complete_master()
UNIVERSE: dict[str, dict[str, Any]] = _build_universe()

RESOLVED: dict[str, str] = {}
DAILY: dict[str, pd.Series] = {}
latest_ticks: dict[str, dict[str, Any]] = {}
active_sockets: set[WebSocket] = set()
status: dict[str, Any] = {
    "last_quote_refresh": None,
    "last_daily_refresh": None,
    "quote_seconds": None,
    "upstox_enabled": bool(UPSTOX_ACCESS_TOKEN),
}


# --------------------------------------------------------------------------
# IST Market Timer (09:15 AM - 03:30 PM IST)
# --------------------------------------------------------------------------
def _next_trading_day(d: datetime) -> datetime:
    nxt = d + timedelta(days=1)
    while nxt.weekday() >= 5 or nxt.strftime("%Y-%m-%d") in MARKET_HOLIDAYS:
        nxt += timedelta(days=1)
    return nxt


def get_market_timer(now_ist: datetime | None = None) -> dict[str, Any]:
    """Compute IST market session status, open/close timestamps, and countdowns."""
    now = now_ist.astimezone(IST) if now_ist else datetime.now(IST)
    today_str = now.strftime("%Y-%m-%d")
    is_weekend = now.weekday() >= 5
    is_holiday = today_str in MARKET_HOLIDAYS
    t = now.time()

    open_dt_today = now.replace(hour=9, minute=15, second=0, microsecond=0)
    close_dt_today = now.replace(hour=15, minute=30, second=0, microsecond=0)
    pre_open_dt_today = now.replace(hour=9, minute=0, second=0, microsecond=0)
    post_close_dt_today = now.replace(hour=16, minute=0, second=0, microsecond=0)

    if not is_weekend and not is_holiday:
        if MARKET_OPEN <= t < MARKET_CLOSE:
            session = "OPEN"
            is_open = True
            seconds_to_close = max(0, int((close_dt_today - now).total_seconds()))
            seconds_to_open = 0
            next_open_dt = _next_trading_day(now).replace(hour=9, minute=15, second=0, microsecond=0)
            recommended_poll_sec = QUOTE_INTERVAL_OPEN
        elif PRE_OPEN_START <= t < MARKET_OPEN:
            session = "PRE_OPEN"
            is_open = False
            seconds_to_open = max(0, int((open_dt_today - now).total_seconds()))
            seconds_to_close = 0
            next_open_dt = open_dt_today
            recommended_poll_sec = QUOTE_INTERVAL_OPEN
        elif MARKET_CLOSE <= t < post_close_dt_today:
            session = "POST_CLOSE"
            is_open = False
            seconds_to_open = int((_next_trading_day(now).replace(hour=9, minute=15, second=0, microsecond=0) - now).total_seconds())
            seconds_to_close = 0
            next_open_dt = _next_trading_day(now).replace(hour=9, minute=15, second=0, microsecond=0)
            recommended_poll_sec = QUOTE_INTERVAL_CLOSED
        elif t < pre_open_dt_today:
            session = "CLOSED"
            is_open = False
            seconds_to_open = max(0, int((open_dt_today - now).total_seconds()))
            seconds_to_close = 0
            next_open_dt = open_dt_today
            recommended_poll_sec = QUOTE_INTERVAL_CLOSED
        else:
            session = "CLOSED"
            is_open = False
            next_open_dt = _next_trading_day(now).replace(hour=9, minute=15, second=0, microsecond=0)
            seconds_to_open = max(0, int((next_open_dt - now).total_seconds()))
            seconds_to_close = 0
            recommended_poll_sec = QUOTE_INTERVAL_CLOSED
    else:
        session = "WEEKEND" if is_weekend else "HOLIDAY"
        is_open = False
        next_open_dt = _next_trading_day(now).replace(hour=9, minute=15, second=0, microsecond=0)
        seconds_to_open = max(0, int((next_open_dt - now).total_seconds()))
        seconds_to_close = 0
        recommended_poll_sec = QUOTE_INTERVAL_CLOSED

    return {
        "timezone": "Asia/Kolkata",
        "now_ist": now.isoformat(),
        "session": session,
        "is_open": is_open,
        "market_open_ist": "09:15:00",
        "market_close_ist": "15:30:00",
        "next_open_ist": next_open_dt.isoformat(),
        "seconds_to_open": seconds_to_open,
        "seconds_to_close": seconds_to_close,
        "recommended_poll_seconds": recommended_poll_sec,
    }


# --------------------------------------------------------------------------
# Upstox V3 Client (LTP, OHLC, Full Quotes, Historical Candles)
# --------------------------------------------------------------------------
def _upstox_headers() -> dict[str, str]:
    if not UPSTOX_ACCESS_TOKEN:
        raise HTTPException(status_code=503, detail="UPSTOX_ACCESS_TOKEN is not configured on the server")
    return {
        "Authorization": f"Bearer {UPSTOX_ACCESS_TOKEN}",
        "Accept": "application/json",
    }


def _resolve_instrument_keys(
    symbols_csv: str | None,
    keys_csv: str | None,
    default_universe_sample: int = 0,
) -> dict[str, str]:
    """Return mapping {instrument_key: display_label}."""
    resolved_map: dict[str, str] = {}

    if keys_csv:
        for raw in keys_csv.split(","):
            k = raw.strip()
            if not k:
                continue
            m = MASTER_BY_KEY.get(k)
            label = m.get("trading_symbol") if m else k
            resolved_map[k] = str(label)

    if symbols_csv:
        for raw in symbols_csv.split(","):
            s = raw.strip().upper()
            if not s:
                continue
            u = UNIVERSE.get(s)
            if u and u.get("instrument_key"):
                resolved_map[str(u["instrument_key"])] = s
                continue
            matches = MASTER_BY_SYMBOL.get(s, [])
            if matches:
                ikey = str(matches[0].get("instrument_key") or "")
                if ikey:
                    resolved_map[ikey] = s

    if not resolved_map and default_universe_sample > 0:
        for s, meta in list(UNIVERSE.items())[:default_universe_sample]:
            if meta.get("instrument_key"):
                resolved_map[str(meta["instrument_key"])] = s

    return resolved_map


async def upstox_get_ltp_v3(instrument_keys: list[str]) -> dict[str, Any]:
    """Call Upstox GET /v3/market-quote/ltp in batches."""
    headers = _upstox_headers()
    merged: dict[str, Any] = {}
    async with httpx.AsyncClient(timeout=20.0) as client:
        for i in range(0, len(instrument_keys), UPSTOX_BATCH_SIZE):
            batch = instrument_keys[i : i + UPSTOX_BATCH_SIZE]
            resp = await client.get(
                f"{UPSTOX_BASE_URL}/v3/market-quote/ltp",
                headers=headers,
                params={"instrument_key": ",".join(batch)},
            )
            resp.raise_for_status()
            payload = resp.json()
            if isinstance(payload.get("data"), dict):
                merged.update(payload["data"])
    return merged


async def upstox_get_ohlc_v3(instrument_keys: list[str], interval: str = "1d") -> dict[str, Any]:
    """Call Upstox GET /v3/market-quote/ohlc in batches."""
    headers = _upstox_headers()
    merged: dict[str, Any] = {}
    async with httpx.AsyncClient(timeout=20.0) as client:
        for i in range(0, len(instrument_keys), UPSTOX_BATCH_SIZE):
            batch = instrument_keys[i : i + UPSTOX_BATCH_SIZE]
            resp = await client.get(
                f"{UPSTOX_BASE_URL}/v3/market-quote/ohlc",
                headers=headers,
                params={"instrument_key": ",".join(batch), "interval": interval},
            )
            resp.raise_for_status()
            payload = resp.json()
            if isinstance(payload.get("data"), dict):
                merged.update(payload["data"])
    return merged


async def upstox_get_full_quotes_v3(instrument_keys: list[str]) -> dict[str, Any]:
    """Call Upstox GET /v3/market-quote/quotes in batches."""
    headers = _upstox_headers()
    merged: dict[str, Any] = {}
    async with httpx.AsyncClient(timeout=20.0) as client:
        for i in range(0, len(instrument_keys), UPSTOX_BATCH_SIZE):
            batch = instrument_keys[i : i + UPSTOX_BATCH_SIZE]
            resp = await client.get(
                f"{UPSTOX_BASE_URL}/v3/market-quote/quotes",
                headers=headers,
                params={"instrument_key": ",".join(batch)},
            )
            resp.raise_for_status()
            payload = resp.json()
            if isinstance(payload.get("data"), dict):
                merged.update(payload["data"])
    return merged


def _tf_to_upstox_unit_interval(tf: str) -> tuple[str, int]:
    mapping: dict[str, tuple[str, int]] = {
        "1m": ("minutes", 1),
        "3m": ("minutes", 3),
        "5m": ("minutes", 5),
        "15m": ("minutes", 15),
        "30m": ("minutes", 30),
        "1h": ("hours", 1),
        "2h": ("hours", 2),
        "4h": ("hours", 4),
        "1D": ("days", 1),
        "1W": ("weeks", 1),
        "1M": ("months", 1),
    }
    return mapping.get(tf, ("minutes", 5))


def _parse_upstox_candle_ts_ms(raw_ts: Any) -> int:
    if isinstance(raw_ts, (int, float)):
        val = int(raw_ts)
        return val * 1000 if val < 10_000_000_000 else val
    if isinstance(raw_ts, str):
        dt = datetime.fromisoformat(raw_ts)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=IST)
        return int(dt.timestamp() * 1000)
    return 0


async def upstox_get_historical_candles_v3(
    instrument_key: str,
    tf: str,
    from_date: str | None = None,
    to_date: str | None = None,
) -> list[list[float]]:
    """
    Fetch historical candles from Upstox V3:
      GET /v3/historical-candle/{instrument_key}/{unit}/{interval}/{to_date}/{from_date}
    Returns rows normalized to [epoch_ms_utc, open, high, low, close, volume].
    """
    headers = _upstox_headers()
    unit, interval = _tf_to_upstox_unit_interval(tf)
    now_ist = datetime.now(IST)
    end_str = to_date or now_ist.strftime("%Y-%m-%d")

    if not from_date:
        days_back = {
            "minutes": 7,
            "hours": 45,
            "days": 400,
            "weeks": 1500,
            "months": 3650,
        }[unit]
        start_str = (now_ist - timedelta(days=days_back)).strftime("%Y-%m-%d")
    else:
        start_str = from_date

    encoded_key = quote(instrument_key, safe="")
    url = f"{UPSTOX_BASE_URL}/v3/historical-candle/{encoded_key}/{unit}/{interval}/{end_str}/{start_str}"

    async with httpx.AsyncClient(timeout=25.0) as client:
        resp = await client.get(url, headers=headers)
        resp.raise_for_status()
        body = resp.json()

    candles_raw = (body.get("data") or {}).get("candles") or []
    normalized: list[list[float]] = []
    for row in candles_raw:
        if not isinstance(row, list) or len(row) < 5:
            continue
        ts_ms = _parse_upstox_candle_ts_ms(row[0])
        o = float(row[1])
        h = float(row[2])
        l = float(row[3])
        c = float(row[4])
        v = int(row[5]) if len(row) > 5 and row[5] is not None else 0
        normalized.append([ts_ms, round(o, 2), round(h, 2), round(l, 2), round(c, 2), v])

    normalized.sort(key=lambda r: r[0])
    return normalized


# --------------------------------------------------------------------------
# yfinance Fallback Refresh Jobs (preserved from main_4.py)
# --------------------------------------------------------------------------
def _all_candidates() -> dict[str, list[str]]:
    return {sym: meta["yf"].split("|") for sym, meta in UNIVERSE.items()}


def _chunks(items: list[Any], n: int) -> list[list[Any]]:
    return [items[i : i + n] for i in range(0, len(items), n)]


def _download(tickers: list[str], period: str, interval: str) -> pd.DataFrame | None:
    if not tickers:
        return None
    try:
        df = yf.download(
            tickers=tickers,
            period=period,
            interval=interval,
            group_by="ticker",
            auto_adjust=False,
            threads=True,
            progress=False,
        )
    except Exception as exc:
        print(f"[yf] download failed ({len(tickers)} tickers, {period}/{interval}): {exc}")
        return None
    if df is None or df.empty:
        return None
    return df


def _close_series(df: pd.DataFrame | None, ticker: str, single: bool = False) -> pd.Series | None:
    if df is None:
        return None
    try:
        if isinstance(df.columns, pd.MultiIndex):
            if ticker not in df.columns.get_level_values(0):
                return None
            sub = df[ticker]
            col = sub["Close"] if "Close" in sub else None
        elif single and "Close" in df:
            col = df["Close"]
        else:
            return None
        if col is None:
            return None
        s = col.dropna()
        return s if len(s) else None
    except Exception:
        return None


def refresh_daily() -> None:
    cands = _all_candidates()
    flat: list[str] = []
    for lst in cands.values():
        for t in lst:
            if t not in flat:
                flat.append(t)

    series_by_ticker: dict[str, pd.Series] = {}
    for chunk in _chunks(flat, CHUNK):
        df = _download(chunk, "10d", "1d")
        for t in chunk:
            s = _close_series(df, t, single=len(chunk) == 1)
            if s is not None:
                series_by_ticker[t] = s

    for sym, lst in cands.items():
        for t in lst:
            if t in series_by_ticker:
                RESOLVED[sym] = t
                DAILY[sym] = series_by_ticker[t]
                break
    status["last_daily_refresh"] = datetime.now(timezone.utc).isoformat()
    print(f"[daily] {len(RESOLVED)}/{len(UNIVERSE)} symbols have data")


def _prev_close(sym: str, last_day: Any) -> float | None:
    s = DAILY.get(sym)
    if s is None or s.empty:
        return None
    earlier = s[[d < last_day for d in s.index.date]]
    if len(earlier):
        return float(earlier.iloc[-1])
    return float(s.iloc[0])


def refresh_quotes_yf() -> int:
    syms = [s for s in UNIVERSE if s in RESOLVED]
    updated = 0
    for chunk in _chunks(syms, CHUNK):
        tickers = [RESOLVED[s] for s in chunk]
        df = _download(tickers, "1d", "1m")
        for sym in chunk:
            tk = RESOLVED[sym]
            meta = UNIVERSE[sym]
            s = _close_series(df, tk, single=len(chunk) == 1)
            ltp: float | None = None
            prev: float | None = None
            if s is not None:
                ltp = float(s.iloc[-1])
                prev = _prev_close(sym, s.index[-1].date())
            if ltp is None:
                d = DAILY.get(sym)
                if d is not None and len(d):
                    ltp = float(d.iloc[-1])
                    prev = float(d.iloc[-2]) if len(d) > 1 else ltp
            if ltp is None or ltp <= 0:
                continue
            if prev is None or prev <= 0:
                prev = ltp
            change = ltp - prev
            latest_ticks[sym] = {
                "symbol": sym,
                "name": meta["name"],
                "kind": meta["kind"],
                "exch": meta["exch"],
                "fno": meta["fno"],
                "instrument_key": meta["instrument_key"],
                "ltp": round(ltp, 2),
                "prevClose": round(prev, 2),
                "change": round(change, 2),
                "changePct": round(change / prev * 100, 2) if prev else 0.0,
                "source": "yfinance",
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
            updated += 1
    return updated


async def refresh_quotes_upstox_overlay() -> int:
    """When UPSTOX_ACCESS_TOKEN is set, enrich mapped universe symbols with Upstox V3 LTP."""
    if not UPSTOX_ACCESS_TOKEN:
        return 0
    key_to_sym = {
        str(meta["instrument_key"]): sym
        for sym, meta in UNIVERSE.items()
        if meta.get("instrument_key")
    }
    if not key_to_sym:
        return 0

    data = await upstox_get_ltp_v3(list(key_to_sym.keys()))
    updated = 0
    for raw_key, item in data.items():
        if not isinstance(item, dict):
            continue
        sym = key_to_sym.get(raw_key) or key_to_sym.get(str(item.get("instrument_token") or ""))
        if not sym:
            continue
        ltp = item.get("last_price")
        if ltp is None or float(ltp) <= 0:
            continue
        ltp_f = float(ltp)
        prev_f = float(item.get("cp") or latest_ticks.get(sym, {}).get("prevClose") or ltp_f)
        change = ltp_f - prev_f
        meta = UNIVERSE[sym]
        latest_ticks[sym] = {
            **latest_ticks.get(sym, {}),
            "symbol": sym,
            "name": meta["name"],
            "kind": meta["kind"],
            "exch": meta["exch"],
            "fno": meta["fno"],
            "instrument_key": meta["instrument_key"],
            "ltp": round(ltp_f, 2),
            "prevClose": round(prev_f, 2),
            "change": round(change, 2),
            "changePct": round(change / prev_f * 100, 2) if prev_f else 0.0,
            "ltq": item.get("ltq"),
            "volume": item.get("volume"),
            "source": "upstox_v3",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        updated += 1
    return updated


async def refresh_quotes() -> int:
    started = time.time()
    updated = await asyncio.to_thread(refresh_quotes_yf)
    if UPSTOX_ACCESS_TOKEN:
        try:
            u_count = await refresh_quotes_upstox_overlay()
            if u_count:
                updated = max(updated, u_count)
        except Exception as exc:
            print(f"[upstox-ltp] overlay failed: {exc}")
    status["last_quote_refresh"] = datetime.now(timezone.utc).isoformat()
    status["quote_seconds"] = round(time.time() - started, 1)
    return updated


# --------------------------------------------------------------------------
# yfinance Candle Builders (preserved from main_4.py)
# --------------------------------------------------------------------------
TF_MAP: dict[str, tuple[str, str, int]] = {
    "1m": ("1m", "5d", 1),
    "3m": ("5m", "1mo", 1),
    "5m": ("5m", "1mo", 1),
    "15m": ("15m", "1mo", 1),
    "30m": ("30m", "1mo", 1),
    "1h": ("60m", "6mo", 1),
    "2h": ("60m", "6mo", 2),
    "4h": ("60m", "1y", 4),
    "1D": ("1d", "2y", 1),
    "1W": ("1wk", "5y", 1),
    "1M": ("1mo", "max", 1),
}
INTRADAY = {"1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h"}
_candle_cache: dict[tuple[str, str, str], tuple[float, list[list[float]]]] = {}


def _aggregate_rows(rows: list[tuple[Any, float, float, float, float, float]], n: int) -> list[list[Any]]:
    out: list[list[Any]] = []
    cur_day = None
    count = 0
    bucket: list[Any] | None = None
    for ts, o, h, l, c, v in rows:
        day = ts.date()
        if day != cur_day:
            cur_day, count, bucket = day, 0, None
        if count % n == 0 or bucket is None:
            bucket = [ts, o, h, l, c, v]
            out.append(bucket)
        else:
            bucket[2] = max(bucket[2], h)
            bucket[3] = min(bucket[3], l)
            bucket[4] = c
            bucket[5] += v
        count += 1
    return out


def _df_to_candles(df: pd.DataFrame, agg: int) -> list[list[float]]:
    df = df.dropna(subset=["Open", "High", "Low", "Close"])
    if df.empty:
        return []
    vol = df["Volume"].fillna(0) if "Volume" in df else pd.Series(0, index=df.index)
    rows = [
        (ts, float(o), float(h), float(l), float(c), float(v))
        for ts, o, h, l, c, v in zip(df.index, df["Open"], df["High"], df["Low"], df["Close"], vol)
    ]
    if agg > 1:
        rows = _aggregate_rows(rows, agg)  # type: ignore[assignment]
    return [
        [int(ts.timestamp() * 1000), round(o, 2), round(h, 2), round(l, 2), round(c, 2), int(v)]
        for ts, o, h, l, c, v in rows
    ]


def _build_candles_yf(yf_symbol: str, tf: str) -> list[list[float]]:
    interval, period, agg = TF_MAP[tf]
    df = yf.Ticker(yf_symbol).history(period=period, interval=interval, auto_adjust=False)
    if df is None or df.empty:
        return []
    return _df_to_candles(df, agg)


# --------------------------------------------------------------------------
# Background Loop with 09:15 - 15:30 IST Market Timer
# --------------------------------------------------------------------------
async def _broadcast() -> None:
    if not active_sockets or not latest_ticks:
        return
    payload = {
        "type": "ticks",
        "market": get_market_timer(),
        "data": list(latest_ticks.values()),
    }
    stale: list[WebSocket] = []
    for ws in list(active_sockets):
        try:
            await ws.send_json(payload)
        except Exception:
            stale.append(ws)
    for ws in stale:
        active_sockets.discard(ws)


async def _market_loop() -> None:
    try:
        await asyncio.to_thread(refresh_daily)
    except Exception as exc:
        print(f"[daily] failed: {exc}")
    last_daily = time.time()
    did_close_snapshot = False
    last_session_date = datetime.now(IST).strftime("%Y-%m-%d")

    while True:
        t0 = time.time()
        timer = get_market_timer()
        now_ist = datetime.now(IST)
        today_str = now_ist.strftime("%Y-%m-%d")
        if today_str != last_session_date:
            last_session_date = today_str
            did_close_snapshot = False

        should_refresh = (
            not latest_ticks
            or timer["is_open"]
            or timer["session"] == "PRE_OPEN"
            or (timer["session"] == "POST_CLOSE" and not did_close_snapshot)
        )

        if should_refresh:
            try:
                n = await refresh_quotes()
                print(
                    f"[quotes:{timer['session']}] {n} updated in "
                    f"{time.time() - t0:.1f}s (next in {timer['recommended_poll_seconds']}s)"
                )
                await _broadcast()
                if timer["session"] == "POST_CLOSE":
                    did_close_snapshot = True
            except Exception as exc:
                print(f"[quotes] failed: {exc}")
        else:
            # Even when closed, broadcast timer countdown to connected clients
            await _broadcast()

        if time.time() - last_daily > DAILY_INTERVAL:
            try:
                await asyncio.to_thread(refresh_daily)
            except Exception as exc:
                print(f"[daily] failed: {exc}")
            last_daily = time.time()

        sleep_for = max(3.0, float(timer["recommended_poll_seconds"]) - (time.time() - t0))
        await asyncio.sleep(sleep_for)


@asynccontextmanager
async def lifespan(_: FastAPI):
    task = asyncio.create_task(_market_loop())
    try:
        yield
    finally:
        task.cancel()


app = FastAPI(title="BharatTrade Market Data + Upstox V3", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/")
async def root() -> dict[str, Any]:
    return {
        "status": "ok",
        "symbols_live": len(latest_ticks),
        "symbols_total": len(UNIVERSE),
        "master_instruments": len(MASTER_BY_KEY),
        "market": get_market_timer(),
    }


@app.get("/api/health")
async def health() -> dict[str, Any]:
    missing = sorted(s for s in UNIVERSE if s not in RESOLVED)
    return {
        "status": "ok",
        "universe": len(UNIVERSE),
        "with_data": len(RESOLVED),
        "live_ticks": len(latest_ticks),
        "master_instruments": len(MASTER_BY_KEY),
        "missing_symbols": missing,
        "market": get_market_timer(),
        **status,
    }


@app.get("/api/me")
async def get_me(user: dict[str, Any] = Depends(require_user)) -> dict[str, Any]:
    return {
        "user_id": user.get("sub"),
        "email": user.get("email"),
        "role": user.get("role"),
        "app_metadata": user.get("app_metadata", {}),
    }


@app.get("/api/market/status")
async def market_status() -> dict[str, Any]:
    return get_market_timer()


@app.get("/api/symbols")
async def symbols(
    kind: str | None = Query(None, description="Optional filter: INDEX, ETF, FX, EQ"),
    include_mf: bool = Query(False, description="Include mutual fund rows if present in master"),
) -> dict[str, Any]:
    items = [
        {k: m[k] for k in ("symbol", "name", "kind", "exch", "fno", "instrument_key", "isin", "lot_size", "tick_size")}
        for m in UNIVERSE.values()
        if (m["symbol"] in RESOLVED or m.get("instrument_key"))
        and (not kind or m["kind"].upper() == kind.upper())
    ]
    result: dict[str, Any] = {"count": len(items), "symbols": items}
    if include_mf:
        result["mutual_funds_count"] = len(MUTUAL_FUNDS)
        result["mutual_funds"] = MUTUAL_FUNDS[:200]
    return result


@app.get("/api/master/search")
async def search_master(
    q: str = Query(..., min_length=1, description="Trading symbol, name, ISIN, or instrument_key"),
    segment: str | None = Query(None, description="e.g. NSE_EQ, NSE_FO, BSE_FO, MCX_FO"),
    instrument_type: str | None = Query(None, description="e.g. EQ, CE, PE, FUT"),
    limit: int = Query(50, ge=1, le=250),
) -> dict[str, Any]:
    ql = q.strip().lower()
    out: list[dict[str, Any]] = []
    for row in MASTER_BY_KEY.values():
        if segment and str(row.get("segment", "")).upper() != segment.upper():
            continue
        if instrument_type and str(row.get("instrument_type", "")).upper() != instrument_type.upper():
            continue
        hay = f"{row.get('trading_symbol', '')} {row.get('name', '')} {row.get('isin', '')} {row.get('instrument_key', '')}".lower()
        if ql in hay:
            out.append(row)
            if len(out) >= limit:
                break
    return {"query": q, "count": len(out), "results": out}


@app.get("/api/options/expiries")
async def get_option_expiries(
    underlying: str = Query(..., description="Underlying symbol, e.g. NIFTY, BANKNIFTY, SENSEX, RELIANCE"),
) -> dict[str, Any]:
    u = underlying.strip().upper()
    contracts = OPTIONS_BY_UNDERLYING.get(u, [])
    expiries = sorted({c["expiry_date"] for c in contracts if c.get("expiry_date")})
    return {"underlying": u, "count": len(expiries), "expiries": expiries}


@app.get("/api/options/chain")
async def get_option_chain(
    underlying: str = Query(..., description="Underlying symbol, e.g. NIFTY, BANKNIFTY, SENSEX, RELIANCE"),
    expiry: str | None = Query(None, description="Optional YYYY-MM-DD expiry filter"),
    strike: float | None = Query(None, description="Optional exact strike price filter"),
    option_type: str | None = Query(None, description="CE or PE"),
) -> dict[str, Any]:
    u = underlying.strip().upper()
    contracts = OPTIONS_BY_UNDERLYING.get(u, [])
    if not contracts:
        raise HTTPException(status_code=404, detail=f"No option contracts found for '{u}' in master")

    expiries = sorted({c["expiry_date"] for c in contracts if c.get("expiry_date")})
    target_expiry = expiry or (expiries[0] if expiries else None)

    filtered: list[dict[str, Any]] = []
    for c in contracts:
        if target_expiry and c.get("expiry_date") != target_expiry:
            continue
        if strike is not None and c.get("strike_price") != strike:
            continue
        if option_type and str(c.get("instrument_type", "")).upper() != option_type.upper():
            continue
        filtered.append(
            {
                "instrument_key": c.get("instrument_key"),
                "trading_symbol": c.get("trading_symbol"),
                "segment": c.get("segment"),
                "option_type": c.get("instrument_type"),
                "strike_price": c.get("strike_price"),
                "expiry_date": c.get("expiry_date"),
                "lot_size": c.get("lot_size"),
                "freeze_quantity": c.get("freeze_quantity"),
                "tick_size": c.get("tick_size"),
                "weekly": c.get("weekly"),
            }
        )

    filtered.sort(key=lambda x: (x.get("strike_price") or 0.0, str(x.get("option_type") or "")))
    return {
        "underlying": u,
        "expiry": target_expiry,
        "available_expiries": expiries,
        "count": len(filtered),
        "contracts": filtered,
    }


@app.get("/api/ticks")
async def get_all_ticks() -> dict[str, Any]:
    return {
        "count": len(latest_ticks),
        "market": get_market_timer(),
        "ticks": list(latest_ticks.values()),
    }


@app.get("/api/upstox/ltp")
async def api_upstox_ltp(
    symbols: str | None = Query(None, description="Comma-separated app/trading symbols"),
    instrument_keys: str | None = Query(None, description="Comma-separated Upstox instrument_keys"),
) -> dict[str, Any]:
    resolved = _resolve_instrument_keys(symbols, instrument_keys, default_universe_sample=10)
    if not resolved:
        raise HTTPException(status_code=400, detail="Provide symbols or instrument_keys")
    try:
        data = await upstox_get_ltp_v3(list(resolved.keys()))
        return {"count": len(data), "market": get_market_timer(), "data": data}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Upstox LTP V3 error: {exc}")


@app.get("/api/upstox/ohlc")
async def api_upstox_ohlc(
    symbols: str | None = Query(None, description="Comma-separated app/trading symbols"),
    instrument_keys: str | None = Query(None, description="Comma-separated Upstox instrument_keys"),
    interval: str = Query("1d", description="Upstox OHLC interval, e.g. 1d, 1m, I1"),
) -> dict[str, Any]:
    resolved = _resolve_instrument_keys(symbols, instrument_keys, default_universe_sample=10)
    if not resolved:
        raise HTTPException(status_code=400, detail="Provide symbols or instrument_keys")
    try:
        data = await upstox_get_ohlc_v3(list(resolved.keys()), interval=interval)
        return {"interval": interval, "count": len(data), "market": get_market_timer(), "data": data}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Upstox OHLC V3 error: {exc}")


@app.get("/api/upstox/quotes")
async def api_upstox_quotes(
    symbols: str | None = Query(None, description="Comma-separated app/trading symbols"),
    instrument_keys: str | None = Query(None, description="Comma-separated Upstox instrument_keys"),
) -> dict[str, Any]:
    resolved = _resolve_instrument_keys(symbols, instrument_keys, default_universe_sample=10)
    if not resolved:
        raise HTTPException(status_code=400, detail="Provide symbols or instrument_keys")
    try:
        data = await upstox_get_full_quotes_v3(list(resolved.keys()))
        return {"count": len(data), "market": get_market_timer(), "data": data}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Upstox Full Quotes V3 error: {exc}")


@app.get("/api/candles")
async def get_candles(
    symbol: str | None = Query(None, description="App symbol like 'NIFTY 50' or 'RELIANCE'"),
    instrument_key: str | None = Query(None, description="Direct Upstox instrument_key like 'NSE_EQ|INE002A01018'"),
    interval: str = Query("5m", description="1m 3m 5m 15m 30m 1h 2h 4h 1D 1W 1M"),
    from_date: str | None = Query(None, description="YYYY-MM-DD (Upstox V3)"),
    to_date: str | None = Query(None, description="YYYY-MM-DD (Upstox V3)"),
    source: str = Query("auto", description="auto | upstox | yf"),
) -> dict[str, Any]:
    if interval not in TF_MAP:
        raise HTTPException(status_code=400, detail=f"interval must be one of {list(TF_MAP)}")

    key = (symbol or "").strip().upper()
    meta = UNIVERSE.get(key) if key else None
    resolved_ikey = instrument_key.strip() if instrument_key else (meta.get("instrument_key") if meta else None)

    if not meta and not resolved_ikey:
        raise HTTPException(status_code=404, detail=f"Unknown symbol or instrument_key '{symbol or instrument_key}'")

    cache_id = resolved_ikey or key
    ttl = 20 if interval in INTRADAY else 300
    cached = _candle_cache.get((cache_id, interval, source))
    if cached and time.time() - cached[0] < ttl:
        return {
            "symbol": key or resolved_ikey,
            "instrument_key": resolved_ikey,
            "interval": interval,
            "source": f"{source}_cached",
            "count": len(cached[1]),
            "candles": cached[1],
        }

    candles: list[list[float]] = []
    used_source = source

    try:
        if source in ("auto", "upstox") and resolved_ikey and UPSTOX_ACCESS_TOKEN:
            candles = await upstox_get_historical_candles_v3(
                instrument_key=resolved_ikey,
                tf=interval,
                from_date=from_date,
                to_date=to_date,
            )
            used_source = "upstox_v3"
        elif source == "upstox" and not UPSTOX_ACCESS_TOKEN:
            raise HTTPException(status_code=503, detail="UPSTOX_ACCESS_TOKEN not set")
    except HTTPException:
        raise
    except Exception as exc:
        if source == "upstox":
            if cached:
                candles = cached[1]
                used_source = "upstox_v3_stale"
            else:
                raise HTTPException(status_code=502, detail=f"Upstox V3 candle error: {exc}")
        print(f"[candles:upstox] fallback to yf for {cache_id}: {exc}")

    if not candles and source in ("auto", "yf") and meta:
        yf_sym = RESOLVED.get(key) or meta["yf"].split("|")[0]
        try:
            candles = await asyncio.to_thread(_build_candles_yf, yf_sym, interval)
            used_source = "yfinance"
        except Exception as exc:
            if cached:
                candles = cached[1]
                used_source = "yf_stale"
            else:
                raise HTTPException(status_code=502, detail=f"Yahoo Finance error: {exc}")

    if candles:
        _candle_cache[(cache_id, interval, source)] = (time.time(), candles)

    return {
        "symbol": key or resolved_ikey,
        "instrument_key": resolved_ikey,
        "interval": interval,
        "source": used_source,
        "count": len(candles),
        "candles": candles,
    }


@app.websocket("/ws/ticks")
async def websocket_ticks(websocket: WebSocket) -> None:
    await websocket.accept()
    active_sockets.add(websocket)
    try:
        if latest_ticks:
            await websocket.send_json(
                {
                    "type": "ticks",
                    "market": get_market_timer(),
                    "data": list(latest_ticks.values()),
                }
            )
        while True:
            await websocket.receive_text()
    except Exception:
        pass
    finally:
        active_sockets.discard(websocket)
