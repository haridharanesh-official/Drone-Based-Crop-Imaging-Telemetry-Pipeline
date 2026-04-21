import json
import os
from dotenv import load_dotenv
from kafka import KafkaConsumer

load_dotenv()

# --- Kafka Configuration ---
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "crop_telemetry")

SASL_USERNAME = os.getenv("KAFKA_USERNAME", None)
SASL_PASSWORD = os.getenv("KAFKA_PASSWORD", None)
SECURITY_PROTOCOL = 'SASL_SSL' if SASL_USERNAME else 'PLAINTEXT'
SASL_MECHANISM = 'PLAIN' if SASL_USERNAME else None

def get_consumer():
    print(f"Connecting to Kafka Broker: {KAFKA_BROKER}")
    if SASL_USERNAME and SASL_PASSWORD:
        return KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=[KAFKA_BROKER],
            security_protocol=SECURITY_PROTOCOL,
            sasl_mechanism=SASL_MECHANISM,
            sasl_plain_username=SASL_USERNAME,
            sasl_plain_password=SASL_PASSWORD,
            value_deserializer=lambda v: json.loads(v.decode('utf-8')),
            auto_offset_reset='earliest'  # Read all previous messages
        )
    else:
        return KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=[KAFKA_BROKER],
            value_deserializer=lambda v: json.loads(v.decode('utf-8')),
            auto_offset_reset='earliest'
        )

def analyze_crop_data(telemetry):
    """Perform some basic mock analysis on the received crop details."""
    alt = telemetry.get("altitude_m", 0)
    batt = telemetry.get("battery_pct", 100)
    metadata = telemetry.get("crop_image_metadata", {})
    status = metadata.get("ai_analysis_status", "Unknown")
    ndvi = metadata.get("ndvi_index", 0.0)

    alerts = []
    if batt < 30:
        alerts.append("LOW_BATTERY")
    if alt < 20:
        alerts.append("LOW_ALTITUDE")
    if status != "Healthy":
        alerts.append(f"CROP_ISSUE_DETECTED: {status}")

    return {
        "ndvi": ndvi,
        "alerts": alerts
    }

def main():
    print("--- Cloud Telemetry Consumer & Analyzer ---")
    try:
        consumer = get_consumer()
    except Exception as e:
        print(f"Failed to connect to Kafka Broker: {e}")
        return

    print(f"Listening on topic '{KAFKA_TOPIC}'...")

    try:
        for message in consumer:
            telemetry = message.value
            
            # Simulated Backend Analysis
            analysis_result = analyze_crop_data(telemetry)
            
            print("\n" + "="*50)
            print("📦 [NEW TELEMETRY RECEIVED]")
            print(f"Drone Timestamp: {telemetry['timestamp']}")
            print(f"Bat: {telemetry['battery_pct']}% | Alt: {telemetry['altitude_m']}m | Spd: {telemetry['speed_mps']}m/s")
            
            print("🖼️ [IMAGE METADATA]")
            metadata = telemetry.get("crop_image_metadata", {})
            print(f"  - Image ID: {metadata.get('image_id')}")
            print(f"  - Sensor: {metadata.get('sensor_type')} | Res: {metadata.get('resolution')}")
            
            print("🧠 [CLOUD ANALYSIS]")
            print(f"  - Calculated NDVI: {analysis_result['ndvi']}")
            if analysis_result['alerts']:
                for alert in analysis_result['alerts']:
                    print(f"  ⚠️ ALERT: {alert}")
            else:
                print("  ✅ All systems nominal. Crop appears healthy.")
                
            print("="*50)
            
    except KeyboardInterrupt:
        print("\nConsumer stopped.")
    finally:
        consumer.close()

if __name__ == "__main__":
    main()
