import json
import time
import random
import logging
import websocket
from kafka import KafkaProducer
from conf.settings import KAFKA_BOOTSTRAP, KAFKA_TOPIC, SYMBOLS, KRAKEN_WS

logger = logging.getLogger(__name__)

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

logger.info(f"Kraken symbols mapping: {KRAKEN_SYMBOL_MAP}")

def kraken_stream():
    """Синхронная версия Kraken потока"""
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    while True:
        try:
            def on_message(ws, message):
                data = json.loads(message)
                
                # Пропускаем служебные сообщения
                if isinstance(data, dict) and data.get("event"):
                    return
                    
                # Обрабатываем тикерные данные
                if isinstance(data, list) and len(data) > 1 and isinstance(data[1], dict):
                    ticker = data[1]
                    raw_pair = data[-1]
                    clean_pair = raw_pair.replace("/", "")
                    symbol = KRAKEN_SYMBOL_MAP.get(clean_pair)
                    
                    # Пропускаем неизвестные символы
                    if not symbol:
                        return

                    standardized = {
                        "exchange": "kraken",
                        "symbol": symbol,
                        "price": float(ticker.get("c", [0])[0]),
                        "volume": float(ticker.get("v", [0, 0])[1]),
                        "timestamp": time.time(),
                    }
                    
                    producer.send(KAFKA_TOPIC, standardized)
                    logger.info(f"Kraken: {symbol} - {standardized['price']}")

            def on_error(ws, error):
                logger.error(f"Kraken WebSocket error: {error}")

            def on_close(ws, close_status_code, close_msg):
                logger.warning("Kraken WebSocket connection closed")

            def on_open(ws):
                subscribe_msg = {
                    "event": "subscribe",
                    "pair": KRAKEN_SYMBOLS,
                    "subscription": {"name": "ticker"},
                }
                ws.send(json.dumps(subscribe_msg))
                logger.info(f"✅ Connected to Kraken WS for {KRAKEN_SYMBOLS}")

            ws = websocket.WebSocketApp(
                KRAKEN_WS,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close,
                on_open=on_open
            )
            
            ws.run_forever()

        except Exception as e:
            logger.error(f"Kraken error: {e}")
            wait = random.uniform(5, 10)
            logger.info(f"Reconnecting Kraken in {wait:.1f}s...")
            time.sleep(wait)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    kraken_stream()