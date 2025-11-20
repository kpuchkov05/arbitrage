#!/bin/bash

# Ждем пока PostgreSQL будет готов
sleep 10

# Инициализируем базу данных Superset
superset db upgrade

# Создаем администратора
superset fab create-admin \
    --username admin \
    --firstname Admin \
    --lastname User \
    --email admin@example.com \
    --password admin123

# Инициализируем роли и разрешения
superset init

echo "=== SUPERSET READY ==="

# Запускаем сервер
superset run -p 8088 --host=0.0.0.0 --with-threads --reload --debugger