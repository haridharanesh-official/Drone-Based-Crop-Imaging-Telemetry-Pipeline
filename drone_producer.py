import json
import time
import random
import os
import base64
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()

# --- Kafka Configuration ---
# To use Upstash or Confluent Cloud, replace these variables or set them in the environment
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "crop_telemetry")

# For cloud providers, you often need SASL/SSL credentials
SASL_USERNAME = os.getenv("KAFKA_USERNAME", None)
SASL_PASSWORD = os.getenv("KAFKA_PASSWORD", None)
SECURITY_PROTOCOL = 'SASL_SSL' if SASL_USERNAME else 'PLAINTEXT'
SASL_MECHANISM = 'PLAIN' if SASL_USERNAME else None

def get_producer():
    print(f"Connecting to Kafka Broker: {KAFKA_BROKER}")
    if SASL_USERNAME and SASL_PASSWORD:
        print("Using SASL_SSL authentication for Cloud Kafka")
        return KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            security_protocol=SECURITY_PROTOCOL,
            sasl_mechanism=SASL_MECHANISM,
            sasl_plain_username=SASL_USERNAME,
            sasl_plain_password=SASL_PASSWORD,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
    else:
        print("Using PLAINTEXT authentication for Local Kafka")
        return KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )

def generate_crop_metadata():
    """Simulates image metadata from drone crop sensors."""
    health_status = random.choices(["Healthy", "Pest Detected", "Water Stress", "Nutrient Deficient"], weights=[0.7, 0.1, 0.1, 0.1])[0]
    return {
        "image_id": f"IMG_{int(time.time() * 1000)}",
        "resolution": "4K",
        "sensor_type": "Multispectral",
        "ai_analysis_status": health_status,
        "ndvi_index": round(random.uniform(0.3, 0.9), 2)
    }

def generate_telemetry_data(base_alt=100.0, base_speed=15.0):
    """Simulates real-time telemetry generation"""
    return {
        "timestamp": int(time.time()),
        "gps": {
            "lat": 37.7749 + random.uniform(-0.01, 0.01),
            "lon": -122.4194 + random.uniform(-0.01, 0.01)
        },
        "altitude_m": round(base_alt + random.uniform(-2.0, 2.0), 2),
        "speed_mps": round(base_speed + random.uniform(-1.0, 1.0), 2),
        "battery_pct": round(random.uniform(20.0, 100.0), 1),
        "crop_image_metadata": generate_crop_metadata()
    }

def main():
    print("--- Drone Based Crop Imaging Telemetry Pipeline (Producer) ---")
    
    try:
        producer = get_producer()
    except Exception as e:
        print(f"Failed to connect to Kafka Broker: {e}")
        print("Ensure your Kafka server is running or credentials are correct.")
        return

    base_alt = 100.0
    try:
        print(f"Starting telemetry stream to topic '{KAFKA_TOPIC}'...")
        while True:
            # Generate raw data
            telemetry = generate_telemetry_data(base_alt=base_alt)
            base_alt += random.uniform(-0.5, 0.5) # slowly change altitude
            
            print(f"\n[Publishing] Altitude: {telemetry['altitude_m']}m, Crop Status: {telemetry['crop_image_metadata']['ai_analysis_status']}")
            
            # Publish to Kafka
            producer.send(KAFKA_TOPIC, value=telemetry)
            producer.flush() # ensure message is sent
            
            time.sleep(2)
            
    except KeyboardInterrupt:
        print("\nDrone Simulator stopped.")
    finally:
        producer.close()

if __name__ == "__main__":
    main()
