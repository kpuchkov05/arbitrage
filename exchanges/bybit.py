# exchanges/bybit.py
import asyncio
import json
import time
import random
import websockets
from aiokafka import AIOKafkaProducer
from conf.settings import KAFKA_BOOTSTRAP, KAFKA_TOPIC, SYMBOLS, BYBIT_WS


async def stream_bybit():
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    await producer.start()

    try:
        while True:
            try:
                async with websockets.connect(
                    BYBIT_WS, ping_interval=20, ping_timeout=10, open_timeout=15
                ) as ws:
                    args = [f"tickers.{s}" for s in SYMBOLS]
                    sub_msg = {"op": "subscribe", "args": args}
                    await ws.send(json.dumps(sub_msg))
                    print(f"✅ Connected to Bybit WS for {args}")

                    async for msg in ws:
                        data = json.loads(msg)
                        if data.get("topic", "").startswith("tickers."):
                            d = data.get("data", {})
                            standardized = {
                                "exchange": "bybit",
                                "symbol": d.get("symbol"),
                                "price": float(d.get("lastPrice", 0.0)),
                                "volume": float(d.get("volume24h", 0.0)),
                                "timestamp": time.time(),
                            }
                            await producer.send_and_wait(
                                KAFKA_TOPIC, json.dumps(standardized).encode("utf-8")
                            )

            except Exception as e:
                print(f"⚠️ Bybit error: {e}")
                wait = random.uniform(5, 10)
                print(f"🔁 Reconnecting Bybit in {wait:.1f}s...")
                await asyncio.sleep(wait)
    finally:
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(stream_bybit())
