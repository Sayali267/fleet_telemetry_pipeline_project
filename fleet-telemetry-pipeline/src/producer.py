"""
Fleet Telemetry Kafka Producer
Simulates a fleet of vehicles publishing real-time telemetry events.
"""

import json
import time
import random
import logging
from datetime import datetime, timezone
from kafka import KafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

KAFKA_BROKER = "localhost:9092"
TOPIC_RAW = "telemetry.raw"
TOPIC_BATTERY = "sensors.battery"
TOPIC_GPS = "sensors.gps"

NUM_VEHICLES = 500
PUBLISH_INTERVAL_SEC = 5

# Simulated fleet operating region: San Francisco Bay Area
LAT_RANGE = (37.2, 37.9)
LON_RANGE = (-122.5, -121.9)

FAULT_CODES = [None, None, None, None, None, "F001", "F002", "F003"]


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
        retries=3,
    )


def generate_vehicle_ids(n: int) -> list:
    return [f"VH-{str(i).zfill(5)}" for i in range(1, n + 1)]


def generate_telemetry(vehicle_id: str, prev: dict) -> dict:
    """Generate a realistic telemetry event with smooth transitions."""
    speed = max(0, min(120, prev.get("speed_mph", 45) + random.gauss(0, 5)))
    battery = max(5, min(100, prev.get("battery_pct", 80) - random.uniform(0, 0.05)))
    lat = prev.get("lat", random.uniform(*LAT_RANGE)) + random.gauss(0, 0.001)
    lon = prev.get("lon", random.uniform(*LON_RANGE)) + random.gauss(0, 0.001)
    charging = battery < 15 or (prev.get("charging", False) and battery < 95)

    return {
        "vehicle_id": vehicle_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "speed_mph": round(speed, 2),
        "battery_pct": round(battery, 2),
        "lat": round(lat, 6),
        "lon": round(lon, 6),
        "odometer_miles": prev.get("odometer_miles", random.randint(1000, 50000)) + round(speed / 720, 2),
        "motor_temp_f": round(random.uniform(120, 180), 1),
        "charging": charging,
        "fault_code": random.choice(FAULT_CODES),
    }


def main():
    producer = create_producer()
    vehicle_ids = generate_vehicle_ids(NUM_VEHICLES)
    vehicle_state: dict = {}

    logger.info(f"Starting telemetry producer — {NUM_VEHICLES} vehicles, interval {PUBLISH_INTERVAL_SEC}s")

    try:
        while True:
            batch_start = time.time()

            for vid in vehicle_ids:
                event = generate_telemetry(vid, vehicle_state.get(vid, {}))
                vehicle_state[vid] = event

                # Publish to raw topic
                producer.send(TOPIC_RAW, key=vid, value=event)

                # Publish to specialized topics
                producer.send(TOPIC_BATTERY, key=vid, value={
                    "vehicle_id": vid,
                    "timestamp": event["timestamp"],
                    "battery_pct": event["battery_pct"],
                    "charging": event["charging"],
                })
                producer.send(TOPIC_GPS, key=vid, value={
                    "vehicle_id": vid,
                    "timestamp": event["timestamp"],
                    "lat": event["lat"],
                    "lon": event["lon"],
                    "speed_mph": event["speed_mph"],
                })

            producer.flush()
            elapsed = time.time() - batch_start
            logger.info(f"Published {NUM_VEHICLES} events in {elapsed:.2f}s")

            sleep_time = max(0, PUBLISH_INTERVAL_SEC - elapsed)
            time.sleep(sleep_time)

    except KeyboardInterrupt:
        logger.info("Producer stopped.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
