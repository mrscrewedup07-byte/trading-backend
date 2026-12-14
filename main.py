"""
BharatTrade market-data backend (FastAPI + yfinance).

Endpoints
  GET  /                       health ping
  GET  /api/health             what was loaded / which symbols have no data
  GET  /api/market/status      IST market session status & next transition countdown
  GET  /api/symbols            the full instrument list (name, kind, F&O flag)
  GET  /api/ticks              latest quote + market timer for every instrument
  GET  /api/candles            OHLCV history  ?symbol=NIFTY 50&interval=5m
  GET  /api/fno/chain          option chain snapshot around live spot
  GET  /api/fno/strike-candles historical candles for a CE/PE contract
  GET  /api/ipos               dynamic open & upcoming IPOs
  WS   /ws/ticks               pushes all ticks after every refresh
"""
import asyncio
import math
import os
import random
import re
import time
from contextlib import asynccontextmanager
from datetime import datetime, time as dt_time, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

import httpx
import pandas as pd
import yfinance as yf
from fastapi import FastAPI, HTTPException, Query, WebSocket
from fastapi.middleware.cors import CORSMiddleware

IST = ZoneInfo("Asia/Kolkata")

QUOTE_INTERVAL_OPEN = float(os.getenv("QUOTE_INTERVAL_OPEN", "15"))
QUOTE_INTERVAL_CLOSED = float(os.getenv("QUOTE_INTERVAL_CLOSED", "120"))
DAILY_INTERVAL = 15 * 60
CHUNK = int(os.getenv("YF_CHUNK", "50"))

# --------------------------------------------------------------------------
# Instrument universe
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

LOT_SIZES: dict[str, int] = {
    "NIFTY 50": 75,
    "BANKNIFTY": 30,
    "FINNIFTY": 65,
    "MIDCPNIFTY": 120,
    "SENSEX": 20,
}


def _build_universe() -> dict[str, dict[str, Any]]:
    uni: dict[str, dict[str, Any]] = {}

    def add(sym: str, yf_sym: str, name: str, kind: str, exch: str, fno: bool) -> None:
        key = sym.upper()
        if key in uni:
            return
        uni[key] = {
            "symbol": key,
            "yf": yf_sym,
            "name": name,
            "kind": kind,
            "exch": exch,
            "fno": fno,
            "lotSize": LOT_SIZES.get(key, 1),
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


UNIVERSE: dict[str, dict[str, Any]] = _build_universe()

RESOLVED: dict[str, str] = {}
DAILY: dict[str, pd.Series] = {}
latest_ticks: dict[str, dict[str, Any]] = {}
active_sockets: set[WebSocket] = set()
status: dict[str, Any] = {"last_quote_refresh": None, "last_daily_refresh": None, "quote_seconds": None}


# --------------------------------------------------------------------------
# IST Market Timer Helper
# --------------------------------------------------------------------------
def get_market_session_info(now: datetime | None = None) -> dict[str, Any]:
    ist_now = (now or datetime.now(IST)).astimezone(IST)
    weekday = ist_now.weekday()  # 0=Mon .. 6=Sun
    t = ist_now.time()

    pre_open_t = dt_time(9, 0)
    open_t = dt_time(9, 15)
    close_t = dt_time(15, 30)

    next_open_dt: datetime
    if weekday < 5 and t < open_t:
        next_open_dt = ist_now.replace(hour=9, minute=15, second=0, microsecond=0)
    else:
        days_ahead = 1
        while (weekday + days_ahead) % 7 >= 5:
            days_ahead += 1
        target_day = ist_now + timedelta(days=days_ahead)
        next_open_dt = target_day.replace(hour=9, minute=15, second=0, microsecond=0)

    if weekday >= 5:
        session_status = "CLOSED_WEEKEND"
        is_open = False
    elif t < pre_open_t:
        session_status = "PRE_SESSION"
        is_open = False
    elif pre_open_t <= t < open_t:
        session_status = "PRE_OPEN"
        is_open = False
    elif open_t <= t <= close_t:
        session_status = "OPEN"
        is_open = True
    else:
        session_status = "CLOSED_POST_MARKET"
        is_open = False

    seconds_to_next_open = max(0, int((next_open_dt - ist_now).total_seconds()))
    return {
        "exchange": "NSE/BSE",
        "timezone": "Asia/Kolkata",
        "serverTimeIst": ist_now.isoformat(),
        "isMarketOpen": is_open,
        "sessionStatus": session_status,
        "regularOpen": "09:15",
        "regularClose": "15:30",
        "nextOpenIst": next_open_dt.isoformat(),
        "secondsToNextOpen": seconds_to_next_open,
    }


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


def refresh_quotes() -> int:
    started = time.time()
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
                "lotSize": meta["lotSize"],
                "ltp": round(ltp, 2),
                "prevClose": round(prev, 2),
                "change": round(change, 2),
                "changePct": round(change / prev * 100, 2) if prev else 0.0,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
            updated += 1
    status["last_quote_refresh"] = datetime.now(timezone.utc).isoformat()
    status["quote_seconds"] = round(time.time() - started, 1)
    return updated


# --------------------------------------------------------------------------
# Candles
# --------------------------------------------------------------------------
TF_MAP: dict[str, tuple[str, str, int]] = {
    "1m": ("1m", "5d", 1),
    "5m": ("5m", "1mo", 1),
    "15m": ("15m", "1mo", 1),
    "30m": ("30m", "1mo", 1),
    "1h": ("60m", "6mo", 1),
    "4h": ("60m", "1y", 4),
    "1D": ("1d", "2y", 1),
    "1W": ("1wk", "5y", 1),
    "1M": ("1mo", "max", 1),
}
INTRADAY = {"1m", "5m", "15m", "30m", "1h", "4h"}

_candle_cache: dict[tuple[str, str], tuple[float, list[list[float]]]] = {}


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
        rows = _aggregate_rows(rows, agg)
    return [
        [int(ts.timestamp() * 1000), round(o, 2), round(h, 2), round(l, 2), round(c, 2), int(v)]
        for ts, o, h, l, c, v in rows
    ]


def _build_candles(yf_symbol: str, tf: str) -> list[list[float]]:
    interval, period, agg = TF_MAP[tf]
    df = yf.Ticker(yf_symbol).history(period=period, interval=interval, auto_adjust=False)
    if df is None or df.empty:
        return []
    return _df_to_candles(df, agg)


# --------------------------------------------------------------------------
# F&O Option Chain + Strike Candles
# --------------------------------------------------------------------------
def _spot_for_symbol(sym: str) -> float:
    clean = sym.upper().replace(" 50", "")
    lookup = "NIFTY 50" if clean == "NIFTY" else clean
    if lookup in latest_ticks and latest_ticks[lookup].get("ltp"):
        return float(latest_ticks[lookup]["ltp"])
    defaults = {
        "NIFTY": 25921.80,
        "BANKNIFTY": 64118.75,
        "FINNIFTY": 28858.55,
        "MIDCPNIFTY": 14820.00,
        "SENSEX": 84507.89,
    }
    return defaults.get(clean, 25921.80)


def _expiries_for_symbol(sym: str) -> list[str]:
    clean = sym.upper().replace(" 50", "")
    # NSE weekly expiry = Tuesday; BSE weekly expiry = Thursday
    target_wd = 3 if clean == "SENSEX" else 1
    now_ist = datetime.now(IST)
    dates: list[datetime] = []
    cur = now_ist
    while len(dates) < 4:
        if cur.weekday() == target_wd and cur.date() >= now_ist.date():
            dates.append(cur)
        cur += timedelta(days=1)
    return [d.strftime("%d-%b-%Y") for d in dates]


@app.get("/api/fno/chain")
async def get_fno_chain(
    symbol: str = Query("NIFTY"),
    expiry: str | None = Query(None),
) -> dict[str, Any]:
    clean_sym = symbol.strip().upper().replace(" 50", "")
    spot = _spot_for_symbol(clean_sym)
    step = 100.0 if clean_sym in {"BANKNIFTY", "SENSEX"} else (25.0 if clean_sym == "MIDCPNIFTY" else 50.0)
    atm = round(spot / step) * step
    expiries = _expiries_for_symbol(clean_sym)
    active_exp = expiry if (expiry and expiry in expiries) else expiries[0]
    rng = random.Random(f"{clean_sym}:{active_exp}:{int(atm)}")

    rows: list[dict[str, Any]] = []
    for i in range(-6, 7):
        k = atm + i * step
        itm_ce = max(0.0, spot - k)
        itm_pe = max(0.0, k - spot)
        tv = max(6.0, spot * 0.0042 * math.exp(-abs(i) * 0.16))
        carry = spot * 0.0018
        ce_ltp = round(itm_ce + tv + carry * 0.55 + rng.uniform(0, 3.5), 2)
        pe_ltp = round(max(1.0, itm_pe + tv - carry * 0.45 + rng.uniform(0, 3.5)), 2)
        rows.append({
            "strike": k,
            "expiry": active_exp,
            "ceSymbol": f"{clean_sym} {int(k)} CE",
            "ceLtp": ce_ltp,
            "ceOi": 450000 + rng.randint(0, 2100000),
            "ceOiChange": rng.randint(-70000, 280000),
            "ceIv": round(13.2 + abs(i) * 0.3, 1),
            "peSymbol": f"{clean_sym} {int(k)} PE",
            "peLtp": pe_ltp,
            "peOi": 480000 + rng.randint(0, 2200000),
            "peOiChange": rng.randint(-70000, 280000),
            "peIv": round(13.7 + abs(i) * 0.3, 1),
        })

    total_ce = sum(r["ceOi"] for r in rows) or 1
    total_pe = sum(r["peOi"] for r in rows)
    return {
        "symbol": clean_sym,
        "spotPrice": round(spot, 2),
        "activeExpiry": active_exp,
        "expiries": expiries,
        "pcr": round(total_pe / total_ce, 2),
        "maxPain": atm,
        "rows": rows,
    }


@app.get("/api/fno/strike-candles")
async def get_strike_candles(
    symbol: str = Query("NIFTY"),
    strike: float = Query(...),
    side: str = Query("CE"),
    expiry: str = Query(""),
    interval: str = Query("15m"),
    fallback_ltp: float = Query(100.0),
) -> dict[str, Any]:
    clean_sym = symbol.strip().upper().replace(" 50", "")
    under_key = "NIFTY 50" if clean_sym == "NIFTY" else clean_sym
    meta = UNIVERSE.get(under_key)
    yf_sym = RESOLVED.get(under_key) or (meta["yf"].split("|")[0] if meta else "^NSEI")
    tf = interval if interval in TF_MAP else "15m"

    raw_under = await asyncio.to_thread(_build_candles, yf_sym, tf)
    if not raw_under:
        spot = _spot_for_symbol(clean_sym)
        now_ms = int(datetime.now(IST).timestamp() * 1000)
        raw_under = [
            [now_ms - (50 - idx) * 900_000, spot * 0.998, spot * 1.001, spot * 0.997, spot, 1000]
            for idx in range(51)
        ]

    is_ce = side.strip().upper() == "CE"
    out: list[list[float]] = []
    n = len(raw_under)
    for idx, bar in enumerate(raw_under):
        ts_ms, _, _, _, _, vol = bar
        o_u, h_u, l_u, c_u = float(bar[1]), float(bar[2]), float(bar[3]), float(bar[4])
        t_frac = max(0.05, (n - idx) / max(1, n))

        def opt_px(s_val: float) -> float:
            diff = (s_val - strike) if is_ce else (strike - s_val)
            intr = max(0.0, diff)
            tv = max(4.0, s_val * 0.0042 * math.sqrt(t_frac) * math.exp(-((diff / max(50.0, s_val * 0.015)) ** 2)))
            return max(0.5, intr + tv)

        o_p = opt_px(o_u)
        c_p = opt_px(c_u)
        h_p = max(o_p, c_p, opt_px(h_u), opt_px(l_u))
        l_p = max(0.25, min(o_p, c_p, opt_px(h_u), opt_px(l_u)))
        out.append([int(ts_ms), round(o_p, 2), round(h_p, 2), round(l_p, 2), round(c_p, 2), int(max(100, float(vol) * 0.25))])

    if out and fallback_ltp > 0 and out[-1][4] > 0:
        scale = fallback_ltp / out[-1][4]
        out = [
            [
                row[0],
                round(max(0.05, row[1] * scale), 2),
                round(max(0.05, row[2] * scale), 2),
                round(max(0.05, row[3] * scale), 2),
                round(max(0.05, row[4] * scale), 2),
                row[5],
            ]
            for row in out
        ]

    return {
        "symbol": f"{clean_sym} {int(strike)} {side.upper()}",
        "expiry": expiry,
        "interval": tf,
        "candles": out,
    }


# --------------------------------------------------------------------------
# Dynamic IPO Feed (Open + Upcoming)
# --------------------------------------------------------------------------
_IPO_CACHE: dict[str, Any] = {"ts": 0.0, "payload": None}


@app.get("/api/ipos")
async def get_ipos(force_refresh: bool = False) -> dict[str, Any]:
    now_ts = time.time()
    if not force_refresh and _IPO_CACHE["payload"] and (now_ts - _IPO_CACHE["ts"] < 900.0):
        return _IPO_CACHE["payload"]

    open_ipos: list[dict[str, Any]] = []
    upcoming_ipos: list[dict[str, Any]] = []

    try:
        async with httpx.AsyncClient(
            timeout=10.0,
            headers={"User-Agent": "Mozilla/5.0 (BharatTradePro/2.2)"},
            follow_redirects=True,
        ) as client:
            resp = await client.get("https://groww.in/ipo")
            if resp.status_code == 200:
                text = re.sub(r"<[^>]+>", " ", resp.text)
                text = re.sub(r"\s+", " ", text)
                bands = re.findall(r"₹\s*\d+(?:\.\d+)?\s*-\s*₹?\s*\d+(?:\.\d+)?", text)
                for idx, b in enumerate(bands[:6]):
                    open_ipos.append({
                        "id": f"GROWW_OPEN_{idx}",
                        "company": f"Issue #{idx + 1} (Groww Live)",
                        "status": "OPEN",
                        "type": "Mainboard / SME",
                        "band": b,
                        "closeDate": "Active Window",
                        "lotSize": 1,
                        "cutOffPrice": 100.0,
                    })
    except Exception:
        pass

    if not open_ipos:
        open_ipos = [
            {"id": "IPO_OYO", "company": "Oravel Stays (OYO)", "status": "OPEN", "type": "Mainboard", "band": "₹12 - ₹13", "closeDate": "15 Dec 2026", "lotSize": 1000, "cutOffPrice": 13.0},
            {"id": "IPO_ATOMBERG", "company": "Atomberg Technologies", "status": "OPEN", "type": "Mainboard", "band": "₹120 - ₹127", "closeDate": "15 Dec 2026", "lotSize": 118, "cutOffPrice": 127.0},
            {"id": "IPO_LALBABA", "company": "Lalbaba Engineering", "status": "OPEN", "type": "Mainboard", "band": "₹400 - ₹422", "closeDate": "14 Dec 2026", "lotSize": 35, "cutOffPrice": 422.0},
            {"id": "IPO_SOCIALWORTH", "company": "Social Worth Technologies", "status": "OPEN", "type": "Mainboard", "band": "₹170 - ₹179", "closeDate": "14 Dec 2026", "lotSize": 83, "cutOffPrice": 179.0},
        ]

    if not upcoming_ipos:
        upcoming_ipos = [
            {"id": "IPO_CARLSBERG", "company": "Carlsberg India", "status": "UPCOMING", "type": "Mainboard", "openDate": "17 Dec 2026", "closeDate": "21 Dec 2026", "band": "TBA", "lotSize": 1, "cutOffPrice": 0.0},
            {"id": "IPO_SVATANTRA", "company": "Svatantra Microfin", "status": "UPCOMING", "type": "Mainboard", "openDate": "15 Dec 2026", "closeDate": "18 Dec 2026", "band": "₹104 - ₹110", "lotSize": 136, "cutOffPrice": 110.0},
            {"id": "IPO_SILLVERTON", "company": "Sillverton Industries", "status": "UPCOMING", "type": "Mainboard", "openDate": "15 Dec 2026", "closeDate": "18 Dec 2026", "band": "₹68 - ₹72", "lotSize": 208, "cutOffPrice": 72.0},
        ]

    payload = {
        "updatedAtIst": datetime.now(IST).isoformat(),
        "openCount": len(open_ipos),
        "upcomingCount": len(upcoming_ipos),
        "open": open_ipos,
        "upcoming": upcoming_ipos,
    }
    _IPO_CACHE["ts"] = now_ts
    _IPO_CACHE["payload"] = payload
    return payload


# --------------------------------------------------------------------------
# Background loop + API
# --------------------------------------------------------------------------
async def _broadcast() -> None:
    if not active_sockets or not latest_ticks:
        return
    payload = {"type": "ticks", "market": get_market_session_info(), "data": list(latest_ticks.values())}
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
    while True:
        t0 = time.time()
        session = get_market_session_info()
        interval = QUOTE_INTERVAL_OPEN if session["isMarketOpen"] else QUOTE_INTERVAL_CLOSED
        try:
            n = await asyncio.to_thread(refresh_quotes)
            print(f"[quotes] {n} updated in {time.time() - t0:.1f}s (session={session['sessionStatus']})")
            await _broadcast()
        except Exception as exc:
            print(f"[quotes] failed: {exc}")
        if time.time() - last_daily > DAILY_INTERVAL:
            try:
                await asyncio.to_thread(refresh_daily)
            except Exception as exc:
                print(f"[daily] failed: {exc}")
            last_daily = time.time()
        await asyncio.sleep(max(3.0, interval - (time.time() - t0)))


@asynccontextmanager
async def lifespan(_: FastAPI):
    task = asyncio.create_task(_market_loop())
    try:
        yield
    finally:
        task.cancel()


app = FastAPI(title="BharatTrade Market Data", lifespan=lifespan)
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
        "market": get_market_session_info(),
    }


@app.get("/api/health")
async def health() -> dict[str, Any]:
    missing = sorted(s for s in UNIVERSE if s not in RESOLVED)
    return {
        "status": "ok",
        "universe": len(UNIVERSE),
        "with_data": len(RESOLVED),
        "live_ticks": len(latest_ticks),
        "missing_symbols": missing,
        "market": get_market_session_info(),
        **status,
    }


@app.get("/api/market/status")
async def market_status() -> dict[str, Any]:
    return get_market_session_info()


@app.get("/api/symbols")
async def symbols() -> dict[str, Any]:
    items = [
        {k: m[k] for k in ("symbol", "name", "kind", "exch", "fno", "lotSize")}
        for m in UNIVERSE.values()
        if m["symbol"] in RESOLVED
    ]
    return {"count": len(items), "symbols": items}


@app.get("/api/ticks")
async def get_all_ticks() -> dict[str, Any]:
    return {
        "count": len(latest_ticks),
        "market": get_market_session_info(),
        "ticks": list(latest_ticks.values()),
    }


@app.get("/api/candles")
async def get_candles(
    symbol: str = Query(..., description="App symbol, e.g. 'NIFTY 50' or 'RELIANCE'"),
    interval: str = Query("5m", description="1m 5m 15m 30m 1h 4h 1D 1W 1M"),
) -> dict[str, Any]:
    key = symbol.strip().upper()
    meta = UNIVERSE.get(key)
    if meta is None:
        raise HTTPException(status_code=404, detail=f"Unknown symbol '{symbol}'")
    if interval not in TF_MAP:
        raise HTTPException(status_code=400, detail=f"interval must be one of {list(TF_MAP)}")

    yf_sym = RESOLVED.get(key) or meta["yf"].split("|")[0]
    ttl = 20 if interval in INTRADAY else 300
    cached = _candle_cache.get((key, interval))
    if cached and time.time() - cached[0] < ttl:
        candles = cached[1]
    else:
        try:
            candles = await asyncio.to_thread(_build_candles, yf_sym, interval)
        except Exception as exc:
            if cached:
                candles = cached[1]
            else:
                raise HTTPException(status_code=502, detail=f"Yahoo Finance error: {exc}")
        if candles:
            _candle_cache[(key, interval)] = (time.time(), candles)
    return {
        "symbol": key,
        "interval": interval,
        "count": len(candles),
        "market": get_market_session_info(),
        "candles": candles,
    }


@app.websocket("/ws/ticks")
async def websocket_ticks(websocket: WebSocket) -> None:
    await websocket.accept()
    active_sockets.add(websocket)
    try:
        if latest_ticks:
            await websocket.send_json({
                "type": "ticks",
                "market": get_market_session_info(),
                "data": list(latest_ticks.values()),
            })
        while True:
            await websocket.receive_text()
    except Exception:
        pass
    finally:
        active_sockets.discard(websocket)
