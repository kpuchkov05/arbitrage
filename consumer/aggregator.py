# consumer/aggregator.py
from kafka import KafkaConsumer
import json
import time
from conf.settings import KAFKA_BOOTSTRAP, KAFKA_TOPIC as TOPIC

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP,
    auto_offset_reset="latest",
    group_id="crypto-agg",
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)

latest = {}
print("✅ Aggregator started")

for msg in consumer:
    data = msg.value
    sym = data["symbol"]
    exch = data["exchange"]
    price = data["price"]

    latest.setdefault(sym, {})[exch] = price

    if len(latest[sym]) > 1:
        max_p = max(latest[sym].values())
        min_p = min(latest[sym].values())
        spread = (max_p - min_p) / min_p * 100
        if spread > 0.3:
            print(f"🚨 {sym} arbitrage {spread:.2f}% between {list(latest[sym].keys())}")
