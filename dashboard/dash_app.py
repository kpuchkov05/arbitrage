# dashboard/web.py
from flask import Flask, render_template, jsonify
from kafka import KafkaConsumer
import json
import threading
from collections import defaultdict, deque
from datetime import datetime, timedelta

app = Flask(__name__)

# Хранилище данных
latest_prices = defaultdict(dict)  # symbol -> {exchange: price}
price_history = defaultdict(lambda: deque(maxlen=1000))  # symbol -> deque of (timestamp, exchange, price)

def kafka_reader():
    consumer = KafkaConsumer(
        'marketdata',
        bootstrap_servers='localhost:9092',
        auto_offset_reset='latest',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
    for msg in consumer:
        data = msg.value
        symbol = data['symbol']
        exchange = data['exchange']
        price = data['price']
        timestamp = datetime.fromtimestamp(data['timestamp'])
        
        # Обновляем последние цены
        latest_prices[symbol][exchange] = price
        
        # Сохраняем историю
        price_history[symbol].append((timestamp, exchange, price))

# Запускаем Kafka reader
threading.Thread(target=kafka_reader, daemon=True).start()

@app.route('/')
def index():
    return '''
    <html>
    <head>
        <title>Crypto Dashboard</title>
        <script src="https://cdn.plot.ly/plotly-latest.min.js"></script>
    </head>
    <body>
        <h1>📈 Realtime Crypto Dashboard</h1>
        <div id="graphs"></div>
        <script>
            async function update() {
                const response = await fetch('/data');
                const data = await response.json();
                const graphs = document.getElementById('graphs');
                graphs.innerHTML = '';
                
                for (const [symbol, history] of Object.entries(data)) {
                    const div = document.createElement('div');
                    div.innerHTML = `<h2>💰 ${symbol}</h2><div id="chart-${symbol.replace('/', '_')}"></div>`;
                    graphs.appendChild(div);
                    
                    const timestamps = history.map(d => d[0]);
                    const prices = history.map(d => d[2]);
                    const exchanges = history.map(d => d[1]);
                    
                    // Группируем по бирже
                    const traces = {};
                    for (let i = 0; i < timestamps.length; i++) {
                        const exch = exchanges[i];
                        if (!traces[exch]) traces[exch] = {x: [], y: [], name: exch, mode: 'lines'};
                        traces[exch].x.push(timestamps[i]);
                        traces[exch].y.push(prices[i]);
                    }
                    
                    Plotly.newPlot(`chart-${symbol.replace('/', '_')}`, Object.values(traces));
                }
                setTimeout(update, 2000);
            }
            update();
        </script>
    </body>
    </html>
    '''

@app.route('/data')
def get_data():
    # Фильтруем последние 5 минут
    cutoff = datetime.now() - timedelta(minutes=5)
    result = {}
    for symbol, history in price_history.items():
        filtered = [
            (t.isoformat(), exch, price)
            for t, exch, price in history
            if t >= cutoff
        ]
        if filtered:
            result[symbol] = filtered
    return jsonify(result)

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=False)