# exchanges/binance.py
import asyncio
import json
import time
import random
import websockets
from aiokafka import AIOKafkaProducer
from conf.settings import KAFKA_BOOTSTRAP, KAFKA_TOPIC, SYMBOLS, BINANCE_WS


async def stream_binance(symbol: str):
    uri = f"{BINANCE_WS}/{symbol.lower()}@trade"
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    await producer.start()

    try:
        while True:
            try:
                async with websockets.connect(
                    uri, ping_interval=20, ping_timeout=10, open_timeout=15
                ) as ws:
                    print(f"✅ Connected to Binance WS for {symbol}")
                    async for msg in ws:
                        data = json.loads(msg)
                        standardized = {
                            "exchange": "binance",
                            "symbol": symbol,
                            "price": float(data.get("p", 0)),
                            "volume": float(data.get("q", 0)),
                            "timestamp": time.time(),
                        }
                        await producer.send_and_wait(
                            KAFKA_TOPIC, json.dumps(standardized).encode("utf-8")
                        )
            except Exception as e:
                print(f"⚠️ Binance {symbol} error: {e}")
                wait = random.uniform(3, 8)
                print(f"🔁 Reconnecting to Binance {symbol} in {wait:.1f}s...")
                await asyncio.sleep(wait)
    finally:
        await producer.stop()
        
        
async def main():
    await asyncio.gather(*(stream_binance(s) for s in SYMBOLS))


if __name__ == "__main__":
    asyncio.run(main())
