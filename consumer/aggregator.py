import asyncio
import json
import logging
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from conf.settings import KAFKA_BOOTSTRAP, KAFKA_TOPIC_RAW, KAFKA_TOPIC_ALERTS, MIN_PROFIT_PERCENT

logger = logging.getLogger(__name__)

class SimpleArbitrage:
    def __init__(self):
        self.prices = {}
    
    def check_opportunity(self, data):
        """Простая проверка арбитража"""
        symbol = data['symbol']
        exchange = data['exchange']
        price = float(data['price'])
        
        if symbol not in self.prices:
            self.prices[symbol] = {}
        
        self.prices[symbol][exchange] = price
        
        # Нужно минимум 2 биржи
        if len(self.prices[symbol]) >= 2:
            prices = list(self.prices[symbol].values())
            spread = (max(prices) - min(prices)) / min(prices) * 100
            
            if spread >= MIN_PROFIT_PERCENT:
                return {
                    'symbol': symbol,
                    'spread': round(spread, 2),
                    'exchanges': list(self.prices[symbol].keys()),
                    'prices': self.prices[symbol],
                    'timestamp': data['timestamp']
                }
        return None

async def find_arbitrage():
    """Поиск арбитражных возможностей"""
    arbitrage = SimpleArbitrage()
    
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC_RAW,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="arbitrage-detector",
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )
    
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    await consumer.start()
    await producer.start()
    
    logger.info("✅ Arbitrage detector started")
    
    try:
        async for msg in consumer:
            data = msg.value
            opportunity = arbitrage.check_opportunity(data)
            
            if opportunity:
                await producer.send_and_wait(KAFKA_TOPIC_ALERTS, opportunity)
                logger.info(f"🚨 ARBITRAGE: {opportunity['symbol']} - {opportunity['spread']}%")
                
    except Exception as e:
        logger.error(f"Arbitrage error: {e}")
    finally:
        await consumer.stop()
        await producer.stop()
        logger.info("Arbitrage detector stopped")

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(find_arbitrage())