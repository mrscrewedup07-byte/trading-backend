
import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any
 
import yfinance as yf
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
 
SYMBOL_MAP: dict[str, str] = {
    "NIFTY 50": "^NSEI",
    "SENSEX": "^BSESN",
    "BANKNIFTY": "^NSEBANK",
    "RELIANCE": "RELIANCE.NS",
    "TCS": "TCS.NS",
    "HDFCBANK": "HDFCBANK.NS",
    "INFY": "INFY.NS",
    "TATAMOTORS": "TATAMOTORS.NS",  # verify this ticker still resolves on Yahoo
    "NIFTYBEES": "NIFTYBEES.NS",
    "GOLDBEES": "GOLDBEES.NS",
    "USDINR": "USDINR=X",  # the app has a USDINR row and FX converter
}
 
POLL_SECONDS = 4
 
latest_ticks: dict[str, dict[str, Any]] = {}
active_sockets: set[WebSocket] = set()
 
 
def _fetch_single_quote(app_symbol: str, yf_symbol: str) -> dict[str, Any] | None:
    ticker = yf.Ticker(yf_symbol)
 
    ltp = None
    prev_close = None
 
    try:
        fast = ticker.fast_info
        ltp = fast.get("lastPrice") or fast.get("regularMarketPrice")
        prev_close = fast.get("previousClose") or fast.get("regularMarketPreviousClose")
    except Exception:
        pass
 
    if ltp is None or prev_close is None:
        # Daily bars: the last close is the latest price, the one before it is
        # the previous close. (The old 1m/2d fallback used the first minute of
        # the window as "previous close", which is wrong.)
        hist = ticker.history(period="5d", interval="1d")
        if not hist.empty and "Close" in hist:
            closes = hist["Close"].dropna()
            if not closes.empty:
                if ltp is None:
                    ltp = float(closes.iloc[-1])
                if prev_close is None:
                    prev_close = float(closes.iloc[-2]) if len(closes) > 1 else float(closes.iloc[-1])
 
    if ltp is None:
        return None
 
    ltp_val = round(float(ltp), 2)
    prev_val = round(float(prev_close if prev_close is not None else ltp_val), 2)
    change = round(ltp_val - prev_val, 2)
    change_pct = round((change / prev_val) * 100, 2) if prev_val else 0.0
 
    return {
        "symbol": app_symbol,
        "yf_symbol": yf_symbol,
        "ltp": ltp_val,
        "prevClose": prev_val,
        "change": change,
        "changePct": change_pct,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
 
 
async def _refresh_one(app_sym: str, yf_sym: str) -> bool:
    try:
        quote = await asyncio.to_thread(_fetch_single_quote, app_sym, yf_sym)
        if quote:
            latest_ticks[app_sym] = quote
            return True
    except Exception as exc:
        print(f"Error fetching {app_sym} ({yf_sym}): {exc}")
    return False
 
 
async def _broadcast_ticks() -> None:
    while True:
        # Fetch all symbols in parallel instead of one after another.
        results = await asyncio.gather(
            *(_refresh_one(a, y) for a, y in SYMBOL_MAP.items())
        )
 
        if any(results) and active_sockets:
            payload = {"type": "ticks", "data": list(latest_ticks.values())}
            stale: list[WebSocket] = []
            for ws in list(active_sockets):
                try:
                    await ws.send_json(payload)
                except Exception:
                    stale.append(ws)
            for ws in stale:
                active_sockets.discard(ws)
 
        # Sleep AFTER fetching so /api/ticks has data right after startup.
        await asyncio.sleep(POLL_SECONDS)
 
 
@asynccontextmanager
async def lifespan(_: FastAPI):
    task = asyncio.create_task(_broadcast_ticks())
    try:
        yield
    finally:
        task.cancel()
 
 
app = FastAPI(title="BharatTrade Yahoo Finance Feed", lifespan=lifespan)
 
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Tighten to your real origin in production
    allow_credentials=False,  # browsers reject "*" combined with credentials
    allow_methods=["*"],
    allow_headers=["*"],
)
 
 
@app.get("/")
async def health() -> dict[str, Any]:
    return {"status": "ok", "symbols": len(latest_ticks)}
 
 
@app.get("/api/ticks")
async def get_all_ticks() -> dict[str, Any]:
    return {"count": len(latest_ticks), "ticks": list(latest_ticks.values())}
 
 
@app.websocket("/ws/ticks")
async def websocket_ticks(websocket: WebSocket) -> None:
    await websocket.accept()
    active_sockets.add(websocket)
    try:
        if latest_ticks:
            await websocket.send_json({"type": "ticks", "data": list(latest_ticks.values())})
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        active_sockets.discard(websocket)
