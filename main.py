import asyncio
from datetime import datetime, timezone
from typing import Any

import yfinance as yf
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(title="BharatTrade Yahoo Finance Feed")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Tighten to ["https://<your-username>.github.io"] in production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

SYMBOL_MAP: dict[str, str] = {
    "NIFTY 50": "^NSEI",
    "SENSEX": "^BSESN",
    "BANKNIFTY": "^NSEBANK",
    "RELIANCE": "RELIANCE.NS",
    "TCS": "TCS.NS",
    "HDFCBANK": "HDFCBANK.NS",
    "INFY": "INFY.NS",
    "TATAMOTORS": "TATAMOTORS.NS",
    "NIFTYBEES": "NIFTYBEES.NS",
    "GOLDBEES": "GOLDBEES.NS",
}

latest_ticks: dict[str, dict[str, Any]] = {}
active_sockets: set[WebSocket] = set()


def _fetch_single_quote(app_symbol: str, yf_symbol: str) -> dict[str, Any] | None:
    ticker = yf.Ticker(yf_symbol)
    fast = getattr(ticker, "fast_info", None)

    ltp = None
    prev_close = None

    if fast is not None:
        ltp = fast.get("lastPrice") or fast.get("regularMarketPrice")
        prev_close = fast.get("previousClose") or fast.get("regularMarketPreviousClose")

    if ltp is None or prev_close is None:
        hist = ticker.history(period="2d", interval="1m")
        if not hist.empty and "Close" in hist:
            closes = hist["Close"].dropna()
            if not closes.empty:
                ltp = float(closes.iloc[-1])
                prev_close = float(closes.iloc[0]) if len(closes) > 1 else ltp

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


async def _broadcast_ticks() -> None:
    while True:
        await asyncio.sleep(4)
        updated_any = False

        for app_sym, yf_sym in SYMBOL_MAP.items():
            try:
                quote = await asyncio.to_thread(_fetch_single_quote, app_sym, yf_sym)
                if quote:
                    latest_ticks[app_sym] = quote
                    updated_any = True
            except Exception as exc:
                print(f"Error fetching {app_sym} ({yf_sym}): {exc}")

        if updated_any and active_sockets:
            payload = {"type": "ticks", "data": list(latest_ticks.values())}
            stale: list[WebSocket] = []
            for ws in list(active_sockets):
                try:
                    await ws.send_json(payload)
                except Exception:
                    stale.append(ws)
            for ws in stale:
                active_sockets.discard(ws)


@app.on_event("startup")
async def on_startup() -> None:
    asyncio.create_task(_broadcast_ticks())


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
        active_sockets.discard(websocket)
    except Exception:
        active_sockets.discard(websocket)
