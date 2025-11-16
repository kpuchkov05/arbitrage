import subprocess
import time
import os
import sys
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from conf.settings import KAFKA_BOOTSTRAP, KAFKA_TOPIC

# Путь к корневой папке проекта
ROOT_DIR = os.path.dirname(os.path.abspath(__file__))

# Список сервисов для запуска
services = [
    ("Binance", [sys.executable, "-m", "exchanges.binance"]),
    ("Coinbase", [sys.executable, "-m", "exchanges.coinbase"]),
    ("Kraken", [sys.executable, "-m", "exchanges.kraken"]),
    ("Bybit", [sys.executable, "-m", "exchanges.bybit"]),
    ("Агрегатор", [sys.executable, "-m", "consumer.aggregator"]),
]


def start_kafka():
    """Запускаем Kafka и Zookeeper через Docker Compose"""
    print("🐳 Запуск контейнеров Kafka и Zookeeper...")
    subprocess.run(["docker", "compose", "-f", "docker-compose.kafka.yml", "up", "-d"])
    print("⏳ Ожидание запуска Kafka (10 секунд)...")
    time.sleep(10)
    print("✅ Kafka успешно запущена!\n")
    
def create_kafka_topics():
    """Создаёт основной топик и служебный __consumer_offsets"""
    admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP)
    topics = [
        NewTopic(name=KAFKA_TOPIC, num_partitions=3, replication_factor=1),
        NewTopic(name="__consumer_offsets", num_partitions=50, replication_factor=1),
    ]
    try:
        admin_client.create_topics(topics, validate_only=False)
        print(f"✅ Топики '{KAFKA_TOPIC}' и '__consumer_offsets' успешно созданы!")
    except Exception as e:
        if "already exists" in str(e).lower():
            print(f"ℹ️ Топики уже существуют.")
        else:
            print(f"⚠️ Ошибка при создании топиков: {e}")
    finally:
        admin_client.close()


def main():
    start_kafka()
    time.sleep(15)
    create_kafka_topics()
    time.sleep(3)

    processes = []
    try:
        for name, cmd in services:
            print(f"🚀 Запуск сервиса: {name} ...")
            p = subprocess.Popen(cmd, cwd=ROOT_DIR)
            processes.append(p)
            time.sleep(3)  # небольшая задержка между стартами

        print("\n✅ Все сервисы успешно запущены!")
        print("📊 Дашборд откроется в браузере автоматически.")
        print("🟥 Чтобы остановить все процессы, нажмите Ctrl+C.\n")

        # Бесконечный цикл до ручной остановки
        while True:
            time.sleep(1)

    except KeyboardInterrupt:
        print("\n🛑 Остановка всех процессов...")
        for p in processes:
            p.terminate()

        print("📦 Остановка контейнеров Kafka и Zookeeper...")
        subprocess.run(["docker", "compose", "-f", "docker-compose.kafka.yml", "down"])

        print("✅ Все процессы и контейнеры успешно остановлены. До встречи! 👋")


if __name__ == "__main__":
    sys.path.append(ROOT_DIR)
    main()

