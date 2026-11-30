import asyncio
import json
import random
from datetime import datetime, timedelta, timezone
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(title="NSE/BSE Trading Backend")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

IST = timezone(timedelta(hours=5, minutes=30))

PRICES = {
    "NIFTY 50": 25514.30,
    "SENSEX": 83021.75,
    "BANKNIFTY": 64635.20,
    "RELIANCE": 1377.50,
    "TCS": 2376.20,
    "HDFCBANK": 846.00,
    "INFY": 1098.00,
    "ICICIBANK": 1640.00,
    "SBIN": 1165.10,
}

IPOS = [
    {
        "name": "Foodlink F&B Holdings (India) Ltd",
        "category": "Mainboard â€¢ NSE/BSE",
        "status": "LIVE",
        "dates": "26 Nov â€“ 30 Nov 2026",
        "minPrice": 181.0,
        "maxPrice": 191.0,
        "lotSize": 78,
        "issueSize": "â‚¹360.76 Cr",
        "subscription": "Open (Closes 30 Nov)",
    },
    {
        "name": "Matangi Rubber Ltd",
        "category": "Mainboard â€¢ NSE/BSE",
        "status": "UPCOMING",
        "dates": "01 Dec â€“ 03 Dec 2026",
        "minPrice": 163.0,
        "maxPrice": 172.0,
        "lotSize": 87,
        "issueSize": "Mainboard Issue",
        "subscription": "Opens 01 Dec",
    },
    {
        "name": "Monomark Engineering India Ltd",
        "category": "Mainboard â€¢ NSE/BSE",
        "status": "UPCOMING",
        "dates": "02 Dec â€“ 04 Dec 2026",
        "minPrice": 60.0,
        "maxPrice": 65.0,
        "lotSize": 225,
        "issueSize": "â‚¹175.50 Cr",
        "subscription": "Opens 02 Dec",
    },
]

def is_nse_open() -> bool:
    now = datetime.now(IST)
    if now.weekday() >= 5:
        return False
    mins = now.hour * 60 + now.minute
    return (9 * 60 + 15) <= mins <= (15 * 60 + 30)

@app.get("/api/ipos")
def get_ipos():
    return IPOS

@app.post("/api/orders")
def create_order(payload: dict):
    # Enforce Kill Switch server-side using IST timestamps
    kill_until = payload.get("kill_switch_until_ist")
    if kill_until:
        unlock_dt = datetime.fromisoformat(kill_until)
        if datetime.now(IST) < unlock_dt:
            return {"ok": False, "error": f"Trading locked until {unlock_dt.isoformat()}"}
    return {"ok": True, "order": payload}

@app.websocket("/ws/ticks")
async def tick_stream(websocket: WebSocket):
    await websocket.accept()
    subscribed = set(PRICES.keys())
    try:
        while True:
            try:
                msg = await asyncio.wait_for(websocket.receive_text(), timeout=2.0)
                data = json.loads(msg)
                if data.get("type") == "subscribe" and isinstance(data.get("symbols"), list):
                    subscribed = set(data["symbols"])
            except asyncio.TimeoutError:
                pass

            if is_nse_open():
                for sym in list(subscribed):
                    if sym in PRICES:
                        pct = random.uniform(-0.0025, 0.0025)
                        PRICES[sym] = round(max(1.0, PRICES[sym] * (1 + pct)), 2)
                        await websocket.send_json({"symbol": sym, "ltp": PRICES[sym]})
    except WebSocketDisconnect:
        pass
import random

class IpoApplication(BaseModel):
    app_id: str
    symbol: str
    company_name: str
    lots: int
    lot_size: int
    bid_price: float
    total_amount: float
    retail_subscription_x: float = 3.5  # e.g., 7.30x for Foodlink F&B
    status: str = "MANDATE_APPROVED"    # MANDATE_APPROVED | ALLOTTED | NOT_ALLOTTED

ipo_applications: list[IpoApplication] = []

@app.post("/api/ipos/apply")
def apply_ipo(app_req: IpoApplication):
    ipo_applications.append(app_req)
    return {"status": "blocked", "application": app_req}

@app.post("/api/ipos/simulate-allotment/{app_id}")
def simulate_ipo_allotment(app_id: str):
    for application in ipo_applications:
        if application.app_id == app_id:
            if application.status != "MANDATE_APPROVED":
                return {"message": "Already processed", "application": application}
            
            # Realistic SEBI lottery probability: 1 / oversubscription (min 15% for demo fun)
            win_prob = min(1.0, max(0.15, 1.0 / max(1.0, application.retail_subscription_x)))
            is_allotted = random.random() <= win_prob
            
            if is_allotted:
                application.status = "ALLOTTED"
                shares_credited = application.lots * application.lot_size
                return {
                    "result": "ALLOTTED",
                    "shares_credited": shares_credited,
                    "avg_price": application.bid_price,
                    "amount_debited": application.total_amount,
                    "application": application
                }
            else:
                application.status = "NOT_ALLOTTED"
                return {
                    "result": "NOT_ALLOTTED",
                    "shares_credited": 0,
                    "amount_unblocked": application.total_amount,
                    "application": application
                }
    return {"error": "Application not found"}
