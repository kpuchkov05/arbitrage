# consumer/to_db.py
import json
import logging
import asyncio
from aiokafka import AIOKafkaConsumer
import asyncpg
from datetime import datetime
from conf.settings import KAFKA_BOOTSTRAP, KAFKA_TOPIC_RAW, DATABASE_URL

logger = logging.getLogger(__name__)

async def create_table(conn):
    """Создаем таблицу если не существует"""
    await conn.execute('''
        CREATE TABLE IF NOT EXISTS market_data (
            id SERIAL PRIMARY KEY,
            symbol TEXT NOT NULL,
            exchange TEXT NOT NULL,
            price DECIMAL(18, 8) NOT NULL,
            volume DECIMAL(18, 8),
            timestamp TIMESTAMP NOT NULL,
            received_at TIMESTAMP DEFAULT NOW()
        )
    ''')
    logger.info("✅ Table market_data ready")

async def save_to_db():
    """Асинхронная версия сохранения в БД"""
    logger.info("🔄 Starting DB Writer...")
    
    # Подключаемся к PostgreSQL
    try:
        conn = await asyncpg.connect(DATABASE_URL.replace("postgresql://", "postgres://"))
        await create_table(conn)
        logger.info("✅ Connected to PostgreSQL")
    except Exception as e:
        logger.error(f"❌ PostgreSQL error: {e}")
        return

    # Подключаемся к Kafka
    try:
        consumer = AIOKafkaConsumer(
            KAFKA_TOPIC_RAW,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='latest',
            group_id="db-writer",
            enable_auto_commit=True
        )
        await consumer.start()
        logger.info("✅ Connected to Kafka")
    except Exception as e:
        logger.error(f"❌ Kafka error: {e}")
        return

    logger.info("🎯 DB Writer started and waiting for messages...")
    
    # Обрабатываем сообщения
    try:
        async for message in consumer:
            try:
                data = message.value
                logger.info(f"📥 Received: {data['symbol']} from {data['exchange']} - {data['price']}")
                
                # Вставляем в БД
                await conn.execute('''
                    INSERT INTO market_data (symbol, exchange, price, volume, timestamp)
                    VALUES ($1, $2, $3, $4, $5)
                ''', data['symbol'], data['exchange'], float(data['price']), 
                    float(data.get('volume', 0)), datetime.fromtimestamp(data['timestamp']))
                
                logger.info(f"💾 Saved: {data['symbol']} from {data['exchange']} - {data['price']:.2f}")
                
            except Exception as e:
                logger.error(f"❌ DB insert error: {e}")
    except Exception as e:
        logger.error(f"❌ Kafka consumer error: {e}")
    finally:
        await consumer.stop()
        await conn.close()

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    asyncio.run(save_to_db())