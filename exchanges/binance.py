import json
import time
import logging
import websocket
from kafka import KafkaProducer
from conf.settings import KAFKA_BOOTSTRAP, KAFKA_TOPIC, SYMBOLS, BINANCE_WS

logger = logging.getLogger(__name__)

def binance_stream():
    """Синхронная версия Binance потока"""
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    while True:
        try:
            def on_message(ws, message):
                data = json.loads(message)
                
                if "data" not in data:
                    return
                    
                ticker = data["data"]
                if ticker.get("e") != "24hrTicker":
                    return

                standardized = {
                    "exchange": "binance",
                    "symbol": ticker["s"],
                    "price": float(ticker["c"]),
                    "volume": float(ticker["v"]),
                    "timestamp": ticker["E"] / 1000.0,
                }
                
                producer.send(KAFKA_TOPIC, standardized)
                logger.info(f"Binance: {ticker['s']} - {ticker['c']}")

            def on_error(ws, error):
                logger.error(f"Binance WebSocket error: {error}")

            def on_close(ws, close_status_code, close_msg):
                logger.warning("Binance WebSocket connection closed")
                # Переподключаемся через 5 секунд
                time.sleep(5)
                binance_stream()

            def on_open(ws):
                subscribe_msg = {
                    "method": "SUBSCRIBE",
                    "params": [f"{s.lower()}@ticker" for s in SYMBOLS],
                    "id": 1
                }
                ws.send(json.dumps(subscribe_msg))
                logger.info(f"✅ Connected to Binance for {SYMBOLS}")

            ws = websocket.WebSocketApp(
                BINANCE_WS,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close,
                on_open=on_open
            )
            
            ws.run_forever()
            
        except Exception as e:
            logger.error(f"Binance error: {e}")
            time.sleep(10)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    binance_stream()