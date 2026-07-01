import os
import json
import time
import requests
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()

API_KEY = os.getenv("OPENAQ_API_KEY")
if not API_KEY:
    raise SystemExit("Missing OPENAQ_API_KEY in .env")

BASE_URL = "https://api.openaq.org/v3"

TOPIC = "openaq.data"
MODE = "backfill"
MAX_PAGES_PER_SENSOR = 50

LOCATION_IDS = [
    9416, 10822, 10830, 10837, 10858, 10871, 10879, 11584, 11585, 11586,
    2928, 2957, 2958, 2960, 2961, 2974, 2982, 2986, 2989, 3043,
    420, 421, 422, 423, 584, 762, 763, 2474, 2515, 2524,
    302031, 302032, 302033, 302034, 302035, 302036, 302037, 302038, 302039,
    3327564
]

DATE_TO = datetime.now(timezone.utc)
DATE_FROM = DATE_TO - timedelta(days=30)

LIMIT = 100
REQUEST_DELAY = 0.25
MAX_RETRIES_429 = 5

headers = {"X-API-Key": API_KEY, "Accept": "application/json"}

def iso_z(dt: datetime) -> str:
    return dt.isoformat().replace("+00:00", "Z")

def delivery_report(err, msg):
    if err is not None:
        print(f"Kafka delivery failed: {err}")
    

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    linger_ms=5,
    retries=5,
)

def get_location_sensors(location_id: int) -> list[int]:
    url = f"{BASE_URL}/locations/{location_id}"
    for attempt in range(MAX_RETRIES_429 + 1):
        r = requests.get(url, headers=headers, timeout=30)
        if r.status_code == 429:
            wait = 2 ** attempt
            time.sleep(wait)
            continue
        r.raise_for_status()
        data = r.json()
        results = data.get("results", [])
        if not results:
            return []
        sensors = results[0].get("sensors", []) or []
        return [s["id"] for s in sensors if "id" in s]
    return []

def fetch_sensor_measurements(sensor_id: int, page: int) -> list[dict]:
    url = f"{BASE_URL}/sensors/{sensor_id}/measurements"
    params = {
        "datetime_from": iso_z(DATE_FROM),
        "datetime_to": iso_z(DATE_TO),
        "limit": LIMIT,
        "page": page,
        "sort": "desc",
    }

    for attempt in range(MAX_RETRIES_429 + 1):
        try:
            r = requests.get(url, headers=headers, params=params, timeout=15)

            if r.status_code in (429, 408):
                wait = 2 ** attempt
                time.sleep(wait)
                continue

            r.raise_for_status()
            data = r.json()
            return data.get("results", [])

        except requests.exceptions.Timeout:
            wait = 2 ** attempt
            time.sleep(wait)
            continue

    print(f"skipping sensor={sensor_id} page={page} after retries")
    return []

seen = set()

print(f"   Producer started. Topic={TOPIC}\n")

sent_total = 0

try:
    for loc_id in LOCATION_IDS:
        sensor_ids = get_location_sensors(loc_id)
        if not sensor_ids:
            print(f"loc={loc_id}: no sensors")
            continue

        print(f"loc={loc_id}: sensors={len(sensor_ids)} {sensor_ids}")

        for sensor_id in sensor_ids:
            page = 1
            sensor_sent = 0

            while True:
                if page > MAX_PAGES_PER_SENSOR:
                    break

                results = fetch_sensor_measurements(sensor_id, page)
                if not results:
                    break

                sent_this_page = 0

                for item in results:
                    period = item.get("period", {}) or {}
                    dt_from = (period.get("datetimeFrom") or {}).get("utc")
                    dt_to = (period.get("datetimeTo") or {}).get("utc")

                    dt_utc = dt_from
                    period_end_utc = dt_to

                    sensors_id = item.get("sensorsId") or sensor_id
                    locations_id = item.get("locationsId") or loc_id

                    if not dt_utc:
                        continue

                    
                    key = (locations_id, sensors_id, dt_utc, item.get("value"))
                    if key in seen:
                        continue
                    seen.add(key)

                    coords = item.get("coordinates", {}) or {}
                    param = item.get("parameter", {}) or {}

                    event = {
                        "mode": MODE,
                        "datetime_utc": dt_utc,
                        "period_end_utc": period_end_utc,
                        "value": item.get("value"),
                        "parameter": param.get("name"),
                        "unit": param.get("units"),
                        "lat": coords.get("latitude"),
                        "lon": coords.get("longitude"),
                        "sensorsId": sensors_id,
                        "locationsId": locations_id,
                        "source": "openaq_v3_sensors_measurements",
                    }

                    future = producer.send(TOPIC, event)
                    
                    try:
                        future.add_errback(lambda exc: print(f"Kafka send error: {exc}"))
                    except Exception:
                        pass

                    sensor_sent += 1
                    sent_total += 1
                    sent_this_page += 1

                producer.flush(timeout=10)
                print(
                    f"loc={loc_id} sensor={sensor_id} page={page} "
                    f"results={len(results)} sent_page={sent_this_page} "
                    f"sent_sensor={sensor_sent} total={sent_total}"
                )

                if len(results) < LIMIT:
                    break

                page += 1
                time.sleep(REQUEST_DELAY)

            time.sleep(REQUEST_DELAY)

        time.sleep(REQUEST_DELAY)

    print(f"\n Done. Total sent: {sent_total}")

except KeyboardInterrupt:
    print("\nstopped.")

finally:
    try:
        producer.flush(timeout=10)
        producer.close(timeout=10)
    except Exception:
        pass
