# exchanges/coinbase.py
import json
import time
import random
import logging
import websocket
from kafka import KafkaProducer
from conf.settings import KAFKA_BOOTSTRAP, KAFKA_TOPIC, SYMBOLS, COINBASE_WS

logger = logging.getLogger(__name__)

COINBASE_SYMBOLS = [s.replace("USDT", "-USD") for s in SYMBOLS]

def coinbase_stream():
    """Синхронная версия Coinbase потока"""
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    while True:
        try:
            def on_message(ws, message):
                data = json.loads(message)
                if data.get("type") == "ticker":
                    standardized = {
                        "exchange": "coinbase",
                        "symbol": data["product_id"].replace("-USD", "USDT"),
                        "price": float(data.get("price", 0.0)),
                        "volume": float(data.get("last_size", 0.0)),
                        "timestamp": time.time(),
                    }
                    producer.send(KAFKA_TOPIC, standardized)
                    logger.info(f"Coinbase: {standardized['symbol']} - {standardized['price']}")

            def on_error(ws, error):
                logger.error(f"Coinbase WebSocket error: {error}")

            def on_close(ws, close_status_code, close_msg):
                logger.warning("Coinbase WebSocket connection closed")

            def on_open(ws):
                subscribe_msg = {
                    "type": "subscribe",
                    "channels": [
                        {"name": "ticker", "product_ids": COINBASE_SYMBOLS}
                    ],
                }
                ws.send(json.dumps(subscribe_msg))
                logger.info(f"✅ Connected to Coinbase WS for {COINBASE_SYMBOLS}")

            ws = websocket.WebSocketApp(
                COINBASE_WS,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close,
                on_open=on_open
            )
            
            ws.run_forever()

        except Exception as e:
            logger.error(f"Coinbase error: {e}")
            wait_time = random.uniform(5, 10)
            logger.info(f"Reconnecting Coinbase in {wait_time:.1f} seconds...")
            time.sleep(wait_time)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    coinbase_stream()