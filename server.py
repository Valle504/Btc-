import asyncio, json, time
from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
import httpx, websockets

KALSHI = "https://external-api.kalshi.com/trade-api/v2"
BINANCE_WS = "wss://stream.binance.com:9443/ws/btcusdt@trade"
clients = set()
latest = {"btc": None, "time": None, "market": None, "yes_ask": None, "no_ask": None, "status": "starting"}
ticks = []

async def btc_feed():
    while True:
        try:
            async with websockets.connect(BINANCE_WS, ping_interval=20, ping_timeout=20) as ws:
                latest["status"] = "BTC live"
                async for raw in ws:
                    d = json.loads(raw)
                    latest["btc"] = float(d["p"])
                    latest["time"] = int(d["T"] / 1000)
                    ticks.append({"time": latest["time"], "price": latest["btc"]})
                    if len(ticks) > 3000: del ticks[:1000]
                    await broadcast()
        except Exception as e:
            latest["status"] = "BTC reconnecting"
            await asyncio.sleep(3)

async def kalshi_feed():
    async with httpx.AsyncClient(timeout=8) as client:
        while True:
            try:
                r = await client.get(f"{KALSHI}/markets", params={"series_ticker":"KXBTC15M","status":"open","limit":100})
                r.raise_for_status()
                markets = r.json().get("markets", [])
                now = time.time()
                markets = [m for m in markets if m.get("close_time") and
                           __import__("datetime").datetime.fromisoformat(m["close_time"].replace("Z","+00:00")).timestamp() > now]
                markets.sort(key=lambda m:m["close_time"])
                m = markets[0] if markets else None
                latest["market"] = m
                latest["yes_ask"] = latest["no_ask"] = None
                if m:
                    ob = await client.get(f"{KALSHI}/markets/{m['ticker']}/orderbook")
                    ob.raise_for_status()
                    book = ob.json().get("orderbook_fp") or {}
                    yes = book.get("yes_dollars", [])
                    no = book.get("no_dollars", [])
                    # Kalshi asks are implied by the best bid on the opposite side.
                    if no: latest["yes_ask"] = max(0.01, 1 - float(no[-1][0]))
                    if yes: latest["no_ask"] = max(0.01, 1 - float(yes[-1][0]))
                latest["status"] = "Kalshi live"
            except Exception:
                latest["status"] = "Kalshi reconnecting / API unavailable"
            await broadcast()
            await asyncio.sleep(3)

async def broadcast():
    if not clients: return
    msg = json.dumps({"snapshot": latest, "ticks": ticks[-2:]})
    dead = []
    for ws in list(clients):
        try: await ws.send_text(msg)
        except Exception: dead.append(ws)
    for ws in dead: clients.discard(ws)

@asynccontextmanager
async def lifespan(app):
    tasks = [asyncio.create_task(btc_feed()), asyncio.create_task(kalshi_feed())]
    yield
    for t in tasks: t.cancel()

app = FastAPI(lifespan=lifespan)

@app.get("/", response_class=HTMLResponse)
async def home():
    return open("index.html", encoding="utf-8").read()

@app.websocket("/live")
async def live(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    try:
        await ws.send_text(json.dumps({"snapshot": latest, "ticks": ticks[-500:]}))
        while True: await ws.receive_text()
    except WebSocketDisconnect:
        clients.discard(ws)
