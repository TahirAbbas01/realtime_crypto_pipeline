import time
import json
import requests
from kafka import KafkaProducer
import kafka.errors

# --- CONFIGURATION ---
# Kafka settings
KAFKA_TOPIC = 'raw_api_events'
KAFKA_SERVER = '127.0.0.1:9092'  # Localhost ki jagah IP use kiya hai

# Binance API URL for BTC price
API_URL = "https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT"

# --- INITIALIZATION ---
try:
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_SERVER],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        # Windows/Docker compatibility ke liye zaruri settings
        api_version=(0, 10, 1),
        request_timeout_ms=30000,
        metadata_max_age_ms=30000,
        retries=5
    )
    print(f"Connected to Kafka at {KAFKA_SERVER}")
except Exception as e:
    print(f"Failed to connect to Kafka: {e}")
    exit(1)

def get_crypto_data():
    """Fetch data from API"""
    try:
        response = requests.get(API_URL, timeout=10)
        response.raise_for_status() 
        data = response.json()
        
        # Spark Windowing ke liye timestamp
        data['event_timestamp'] = time.time() 
        return data
    except Exception as e:
        print(f"Error fetching data: {e}")
        return None

# --- MAIN LOOP ---
if __name__ == "__main__":
    print("Producer is running... Press Ctrl+C to stop.")
    
    try:
        while True:
            price_data = get_crypto_data()
            
            if price_data:
                try:
                    # Data bhejte waqt metadata update ka intezar karein
                    producer.send(KAFKA_TOPIC, value=price_data)
                    print(f"Sent to Kafka: {price_data}")
                except kafka.errors.KafkaTimeoutError:
                    print("Timeout error! Kafka is busy or metadata is updating...")
            
            # 2 seconds ka gap
            time.sleep(2)
            
    except KeyboardInterrupt:
        print("\nProducer stopped.")
    finally:
        producer.close()