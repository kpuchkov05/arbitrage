# exchanges/coinbase.py
import asyncio
import json
import random
import time
import aiohttp
from aiokafka import AIOKafkaProducer
from conf.settings import KAFKA_BOOTSTRAP, KAFKA_TOPIC, SYMBOLS, COINBASE_WS

COINBASE_SYMBOLS = [s.replace("USDT", "-USD") for s in SYMBOLS]


async def stream_coinbase():
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    await producer.start()

    try:
        while True:
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(
                        COINBASE_WS,
                        heartbeat=20,
                        timeout=30,
                        receive_timeout=30,
                    ) as ws:
                        subscribe_msg = {
                            "type": "subscribe",
                            "channels": [
                                {"name": "ticker", "product_ids": COINBASE_SYMBOLS}
                            ],
                        }
                        await ws.send_json(subscribe_msg)
                        print(f"✅ Connected to Coinbase WS for {COINBASE_SYMBOLS}")

                        async for msg in ws:
                            if msg.type == aiohttp.WSMsgType.TEXT:
                                data = json.loads(msg.data)

                                if data.get("type") == "ticker":
                                    standardized = {
                                        "exchange": "coinbase",
                                        "symbol": data["product_id"].replace("-USD", "USDT"),
                                        "price": float(data.get("price", 0.0)),
                                        "volume": float(data.get("last_size", 0.0)),
                                        "timestamp": time.time(),
                                    }

                                    await producer.send_and_wait(
                                        KAFKA_TOPIC,
                                        json.dumps(standardized).encode("utf-8"),
                                    )

                            elif msg.type == aiohttp.WSMsgType.ERROR:
                                print("⚠️ Coinbase WS error:", msg)
                                break

            except Exception as e:
                print(f"⚠️ Coinbase connection error: {e}")
                wait_time = random.uniform(5, 10)
                print(f"🔁 Reconnecting in {wait_time:.1f} seconds...")
                await asyncio.sleep(wait_time)
    finally:
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(stream_coinbase())
