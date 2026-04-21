# Laboratory Report: Drone Based Crop Imaging Telemetry Pipeline
## To use cloud authentication, simply set these environment variables before running the files:

KAFKA_BROKER
KAFKA_USERNAME (Your API Key)
KAFKA_PASSWORD (Your API Secret)
## AIM
This experiment aims to provide hands-on exposure to a drone based crop imaging telemetry pipeline. It connects sensing, communication, processing, and decision-making in a realistic IoT workflow. It helps learners understand both technical implementation and real-world deployment relevance.

## Components Used
- **Drone Simulator**: A Python script (`drone_producer.py`) simulating GPS telemetry, flight parameters (altitude, speed, battery), and crop imaging metadata.
- **Message Broker**: Apache Kafka (local or cloud-hosted), facilitating high-throughput, low-latency streaming of telemetry.
- **Cloud Backend Analyst**: A Python script (`cloud_consumer.py`) subscribing to the Kafka topic, extracting data, calculating insights (NDVI), and generating alerts based on the crop image and flight parameters.

## Description of Implementation
We developed a working prototype connecting simulated drone flight software to a cloud integration component via an Apache Kafka broker. 

1. **Hardware Configuration**: We designed the scripts to be hardware agnostic. In a physical setup, the drone would transmit via LTE, 5G, or LoRa to a ground station, which acts as the Kafka publisher. Our scripts read Kafka connection configurations securely via environment variables (supporting both PLAINTEXT localhost brokers and SASL_SSL cloud-hosted providers like Confluent Cloud).
2. **Firmware / Software**: We utilized lightweight Python messaging with `kafka-python`. The producer categorizes the data into standard JSON payloads that merge sensor telemetry and image features.
3. **Module Verification**: Communication is verified via the Producer flushing payloads dynamically into a specific topic (`crop_telemetry`), and the Consumer continuously polling that topic with real-time payload logging.

## Observation and Behavior under Test Conditions
- **Real-Time Data Streams**: The producer generates dynamic values (e.g., oscillating altitude and GPS variance) providing an accurate portrayal of a floating drone.
- **Asynchronous Decoupling**: Because Kafka manages message delivery, if the `cloud_consumer` is taken offline temporarily, it will resume reading the latest messages upon reconnection depending on consumer group rules (or latest offsets if auto-offset reset is enabled).

## Practical Issues Identified
- **Network Latency & Disconnects**: While simulating locally is flawless, real flights face variable cellular bandwidth. Image size is often an issue (Kafka caps default payloads at 1MB). **Solution implemented**: Transmit image metadata with analytical summaries (like NDVI index and AI health status) over the real-time pipe, while huge RAW image files are uploaded asynchronously to cloud buckets (e.g., S3).
- **Security**: Hardcoding broker IPs without authentication risks data leakage and hijacking. **Solution implemented**: The code supports SASL_SSL authentication patterns to handle connection strings for managed cloud Kafka environments without exposing parameters in source code.
- **Power Usage**: Continuous transmission uses heavy battery. Telemetry streaming schedules must be balanced against available payload battery thresholds (we simulate low-battery alerting in the consumer).

## Intended Application Domain Breakdown
This telemetry framework directly translates to **Precision Agriculture**.
- **Automated Surveying**: The exact pipeline allows farmers to monitor vast fields autonomously.
- **Real-time Infestation Control**: When the AI metadata detects 'Pest Detected' or 'Water Stress', the backend pushes an immediate push notification to the farmer, mapped directly to the GPS location obtained simultaneously in the pipeline.
- **Dynamic Routing**: Low drone altitude or low battery telemetry triggers immediate automated Return To Home (RTH) commands from the ground station to prevent drone loss.

## Commands
- **initiator**
.\start_local_kafka.bat #initiator
python cloud_consumer.py
python drone_producer.py

## Conclusion
The simulated data flow mimics modern, industrial IoT workflows deployed in large-scale agribusinesses. Employing Kafka effectively demonstrates scalable message queueing, guaranteeing that the high frequency telemetry streams from moving devices are successfully ingested by cloud processing pipelines without system blockages. 
