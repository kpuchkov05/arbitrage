# consumer/to_db.py
import json
import time
from kafka import KafkaConsumer
import psycopg2
from psycopg2 import OperationalError
from psycopg2.extras import execute_values
from datetime import datetime
import os

# Настройки из переменных окружения
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
DB_HOST = os.getenv("DB_HOST", "postgres")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASS = os.getenv("DB_PASS", "mysecretpassword")
DB_NAME = os.getenv("DB_NAME", "crypto")

# --- Повторные попытки подключения к PostgreSQL ---
conn = None
for attempt in range(1, 11):
    try:
        print(f"🔍 Попытка подключения к PostgreSQL ({attempt}/10)...")
        conn = psycopg2.connect(
            host=DB_HOST,
            database=DB_NAME,
            user=DB_USER,
            password=DB_PASS
        )
        print("✅ Успешное подключение к PostgreSQL")
        break
    except OperationalError as e:
        print(f"⏳ Ошибка подключения: {e}")
        time.sleep(5)
else:
    raise Exception("❌ Не удалось подключиться к PostgreSQL после 10 попыток")

cur = conn.cursor()

# Создаём таблицу, если не существует
cur.execute("""
    CREATE TABLE IF NOT EXISTS marketdata (
        id SERIAL PRIMARY KEY,
        symbol TEXT NOT NULL,
        exchange TEXT NOT NULL,
        price FLOAT NOT NULL,
        volume FLOAT,
        timestamp TIMESTAMP NOT NULL
    )
""")
conn.commit()

# --- Подключение к Kafka ---
print("🔌 Подключение к Kafka...")
consumer = KafkaConsumer(
    'marketdata',
    bootstrap_servers=KAFKA_BOOTSTRAP,
    auto_offset_reset='latest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)
print("✅ Kafka consumer запущен")

# --- Чтение и запись данных ---
batch = []
BATCH_SIZE = 100

for msg in consumer:
    data = msg.value
    batch.append((
        data['symbol'],
        data['exchange'],
        float(data['price']),
        float(data.get('volume', 0)),
        datetime.fromtimestamp(data['timestamp'])
    ))
    
    if len(batch) >= BATCH_SIZE:
        try:
            execute_values(
                cur,
                "INSERT INTO marketdata (symbol, exchange, price, volume, timestamp) VALUES %s",
                batch
            )
            conn.commit()
            print(f"✅ Записано {len(batch)} записей в PostgreSQL")
            batch = []
        except Exception as e:
            print(f"⚠️ Ошибка записи в БД: {e}")
            conn.rollback()
            batch = []