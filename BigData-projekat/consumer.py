import os
import csv
import json
from kafka import KafkaConsumer

TOPIC = "openaq.data"
GROUP_ID = "openaq-backfill-writer"
OUT = "data/openaq_backfill.csv"

os.makedirs("data", exist_ok=True)

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="localhost:9092",
    group_id=GROUP_ID,
    auto_offset_reset="earliest",   
    enable_auto_commit=True,
    value_deserializer=lambda b: json.loads(b.decode("utf-8")),
)

fieldnames = [
    "datetime_utc",
    "period_end_utc",
    "parameter",
    "unit",
    "value",
    "lat",
    "lon",
    "sensorsId",
    "locationsId",
    "source",
]

file_exists = os.path.exists(OUT)

with open(OUT, "a", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=fieldnames)
    if not file_exists:
        writer.writeheader()

    print(f"Consumer started. Topic={TOPIC} -> {OUT}")

    count = 0
    for msg in consumer:
        event = msg.value or {}
        if event.get("mode") != "backfill":
            continue

        row = {k: event.get(k) for k in fieldnames}
        writer.writerow(row)
        f.flush()

        count += 1
        if count % 1000 == 0:
            print(f"Consumer wrote {count} rows")

