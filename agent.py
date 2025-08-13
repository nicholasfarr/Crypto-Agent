# agent.py
import os, json, asyncio, websockets, time
from collections import deque
from datetime import datetime, timezone, timedelta
from dateutil.parser import isoparse
from openai import OpenAI
from dotenv import load_dotenv
import os

# Load .env file
load_dotenv()

OPENAI_MODEL = "gpt-4o-mini"
SYMBOL = "BTC-USD"





MAX_TRADES = 5000  # ~recent buffer


api_key = os.getenv("OPENAI_API_KEY") or os.getenv("openai_key")
if not api_key:
    raise RuntimeError("Missing OPENAI_API_KEY in .env or environment")

client = OpenAI(api_key=api_key)

trades = deque(maxlen=MAX_TRADES)


# --- simple analytics ---
def now_utc(): return datetime.now(timezone.utc)

def filter_trades(minutes=5):
    cutoff = now_utc() - timedelta(minutes=minutes)
    return [t for t in trades if t["ts"] >= cutoff]

def vwap(minutes=5):
    xs = filter_trades(minutes)
    if not xs: return None
    num = sum(t["price"] * t["size"] for t in xs)
    den = sum(t["size"] for t in xs)
    return num/den if den else None

def avg_price(minutes=5):
    xs = filter_trades(minutes)
    return (sum(t["price"] for t in xs)/len(xs)) if xs else None

def max_trade(minutes=5):
    xs = filter_trades(minutes)
    return max(xs, key=lambda t: t["size"]) if xs else None

# --- CLI loop ---
import asyncio

async def repl():
    print("Live agent ready. Ask things like:")
    print("  - last 5 min vwap?")
    print("  - biggest trade in 2 minutes?")
    print("  - average price over 10 min")
    while True:
        # non-blocking read so websocket can keep running
        q = (await asyncio.to_thread(input, "> ")).strip()
        if not q:
            continue
        if q.lower() in {"quit", "exit"}:
            break
        tool, args = plan_tool_call(q)
        res = TOOLS[tool]["fn"](**args)
        if res is None:
            print("Not enough data yet—give the feed a moment.")
        else:
            if tool == "max_trade":
                print(f"Max trade (last {args['minutes']}m): size={res['size']:.6f} at ${res['price']:.2f} @ {res['ts']}")
            else:
                print(f"{tool.upper()} (last {args['minutes']}m): {res:.2f}")
# --- Coinbase WebSocket consumer ---
async def coinbase_stream():
    url = "wss://ws-feed.exchange.coinbase.com"
    sub = {"type":"subscribe","channels":[{"name":"matches","product_ids":[SYMBOL]}]}
    async with websockets.connect(url, ping_interval=20) as ws:
        await ws.send(json.dumps(sub))
        while True:
            msg = json.loads(await ws.recv())
            if msg.get("type") == "match" and msg.get("product_id") == SYMBOL:
                ts = isoparse(msg["time"])  # ISO 8601
                price = float(msg["price"])
                size = float(msg["size"])
                trades.append({"ts": ts, "price": price, "size": size})
            # Throttle log
            if len(trades) % 100 == 0 and len(trades) > 0:
                latest = trades[-1]
                print(f"[feed] {len(trades)} trades, last: {latest['price']:.2f} at {latest['ts']}")
                


TOOLS = {
    "vwap": {"fn": vwap, "schema": {"minutes": {"type": "integer", "min":1, "max":15}}},
    "avg_price": {"fn": avg_price, "schema": {"minutes": {"type": "integer", "min":1, "max":15}}},
    "max_trade": {"fn": max_trade, "schema": {"minutes": {"type": "integer", "min":1, "max":15}}},
}


# --- LLM planner: map NL question -> tool call ---
SYSTEM = """You are a planner that selects ONE tool call as JSON.
Allowed tools: vwap(minutes), avg_price(minutes), max_trade(minutes).
Constraints: minutes is 1..15. If user asks outside range, clamp.
If buffer likely empty, still produce a valid call (we will handle None).
Output ONLY JSON like: {"tool":"vwap","args":{"minutes":5}}"""

def plan_tool_call(user_q):
    msg = [
        {"role":"system","content":SYSTEM},
        {"role":"user","content":f"Symbol is {SYMBOL}. Question: {user_q}"}
    ]
    resp = client.chat.completions.create(model=OPENAI_MODEL, messages=msg, temperature=0)
    txt = resp.choices[0].message.content.strip()
    try:
        obj = json.loads(txt)
        tool = obj.get("tool"); args = obj.get("args", {})
        if tool in TOOLS:
            m = int(args.get("minutes", 5))
            m = max(1, min(15, m))
            return tool, {"minutes": m}
    except Exception:
        pass
    return "vwap", {"minutes": 5}



async def coinbase_stream():
     url = "wss://ws-feed.exchange.coinbase.com"
     sub = {"type":"subscribe","channels":[{"name":"matches","product_ids":[SYMBOL]}]}
     async with websockets.connect(url, ping_interval=20) as ws:
         print("[feed] connected to Coinbase ws-feed")
         await ws.send(json.dumps(sub))
         while True:
             msg = json.loads(await ws.recv())
             if msg.get("type") == "match" and msg.get("product_id") == SYMBOL:
                 ts = isoparse(msg["time"])
                 price = float(msg["price"])
                 size = float(msg["size"])
                 trades.append({"ts": ts, "price": price, "size": size})
             if len(trades) % 100 == 0 and len(trades) > 0:
                 latest = trades[-1]
                 print(f"[feed] {len(trades)} trades, last: {latest['price']:.2f} at {latest['ts']}")

async def main():
    consumer = asyncio.create_task(coinbase_stream())
    try:
        await repl()
    finally:
        consumer.cancel()

if __name__ == "__main__":
    asyncio.run(main())