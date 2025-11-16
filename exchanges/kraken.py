# exchanges/kraken.py
import asyncio
import json
import time
import random
import websockets
from aiokafka import AIOKafkaProducer
from conf.settings import KAFKA_BOOTSTRAP, KAFKA_TOPIC, SYMBOLS, KRAKEN_WS

KRAKEN_SYMBOLS = []
KRAKEN_SYMBOL_MAP = {}

for s in SYMBOLS:
    if s.startswith("BTC"):
        base = "XBT"
        quote = s[6:]
    else:
        base = s[:-4]
        quote = "USDT"
    kraken_pair = f"{base}/{quote}"
    KRAKEN_SYMBOLS.append(kraken_pair)
    clean_pair = kraken_pair.replace("/", "")
    KRAKEN_SYMBOL_MAP[clean_pair] = s

print(f"🔧 SYMBOLS = {SYMBOLS}")
print(f"🔧 KRAKEN_SYMBOLS = {KRAKEN_SYMBOLS}")
print(f"🔧 KRAKEN_SYMBOL_MAP = {KRAKEN_SYMBOL_MAP}")

async def stream_kraken():
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    await producer.start()

    try:
        while True:
            try:
                async with websockets.connect(
                    KRAKEN_WS, ping_interval=20, ping_timeout=10, open_timeout=15
                ) as ws:
                    subscribe_msg = {
                        "event": "subscribe",
                        "pair": KRAKEN_SYMBOLS,
                        "subscription": {"name": "ticker"},
                    }
                    await ws.send(json.dumps(subscribe_msg))
                    print(f"✅ Connected to Kraken WS for {KRAKEN_SYMBOLS}")

                    async for msg in ws:
                        data = json.loads(msg)
                        if isinstance(data, list) and len(data) > 1 and isinstance(data[1], dict):
                            ticker = data[1]
                            raw_pair = data[-1]
                            clean_pair = raw_pair.replace("/", "")
                            symbol = KRAKEN_SYMBOL_MAP.get(clean_pair, clean_pair)

                            standardized = {
                                "exchange": "kraken",
                                "symbol": symbol,
                                "price": float(ticker.get("c", [0])[0]),
                                "volume": float(ticker.get("v", [0, 0])[1]),
                                "timestamp": time.time(),
                            }
                            await producer.send_and_wait(
                                KAFKA_TOPIC, json.dumps(standardized).encode("utf-8")
                            )

            except Exception as e:
                print(f"⚠️ Kraken error: {e}")
                wait = random.uniform(5, 10)
                print(f"🔁 Reconnecting Kraken in {wait:.1f}s...")
                await asyncio.sleep(wait)
    finally:
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(stream_kraken())
