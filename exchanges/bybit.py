import json
import time
import random
import logging
import websocket
from kafka import KafkaProducer
from conf.settings import KAFKA_BOOTSTRAP, KAFKA_TOPIC, SYMBOLS, BYBIT_WS

logger = logging.getLogger(__name__)

def bybit_stream():
    """Синхронная версия Bybit потока"""
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    while True:
        try:
            def on_message(ws, message):
                data = json.loads(message)
                if data.get("topic", "").startswith("tickers."):
                    d = data.get("data", {})
                    standardized = {
                        "exchange": "bybit",
                        "symbol": d.get("symbol"),
                        "price": float(d.get("lastPrice", 0.0)),
                        "volume": float(d.get("volume24h", 0.0)),
                        "timestamp": time.time(),
                    }
                    producer.send(KAFKA_TOPIC, standardized)
                    logger.info(f"Bybit: {d.get('symbol')} - {d.get('lastPrice')}")

            def on_error(ws, error):
                logger.error(f"Bybit WebSocket error: {error}")

            def on_close(ws, close_status_code, close_msg):
                logger.warning("Bybit WebSocket connection closed")

            def on_open(ws):
                args = [f"tickers.{s}" for s in SYMBOLS]
                sub_msg = {"op": "subscribe", "args": args}
                ws.send(json.dumps(sub_msg))
                logger.info(f"✅ Connected to Bybit WS for {args}")

            ws = websocket.WebSocketApp(
                BYBIT_WS,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close,
                on_open=on_open
            )
            
            ws.run_forever()

        except Exception as e:
            logger.error(f"Bybit error: {e}")
            wait = random.uniform(5, 10)
            logger.info(f"Reconnecting Bybit in {wait:.1f}s...")
            time.sleep(wait)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    bybit_stream()