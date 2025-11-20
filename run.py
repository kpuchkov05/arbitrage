import time
import logging
import threading
from exchanges.binance import binance_stream
from exchanges.bybit import bybit_stream
from exchanges.coinbase import coinbase_stream
from exchanges.kraken import kraken_stream

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def run_stream(stream_func, name):
    """Запуск потока с перезапуском при ошибках"""
    while True:
        try:
            logger.info(f"Starting {name}")
            stream_func()
        except Exception as e:
            logger.error(f"{name} failed: {e}")
            logger.info(f"Restarting {name} in 10 seconds...")
            time.sleep(10)

def main():
    """Запуск всех потоков в отдельных тредах"""
    streams = [
        (binance_stream, "Binance"),
        (bybit_stream, "Bybit"),
        (coinbase_stream, "Coinbase"), 
        (kraken_stream, "Kraken")
    ]
    
    threads = []
    for stream_func, name in streams:
        thread = threading.Thread(target=run_stream, args=(stream_func, name))
        thread.daemon = True
        thread.start()
        threads.append(thread)
        time.sleep(1)  # Небольшая задержка между запусками
    
    # Бесконечно ждем
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        logger.info("Stopped by user")

if __name__ == "__main__":
    main()