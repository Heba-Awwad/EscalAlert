
import csv
import json
import re
import time
import argparse
from pathlib import Path
from datetime import datetime, timezone
from collections import Counter
from kafka import KafkaProducer

DATA_DIR = Path("data/raw/20261115")
RATE_TOPICS = ("gdelt-rate-500-v1", "gdelt-rate-1000-v1", "gdelt-rate-2000-v1")
SERVER = "127.0.0.1:9092"

parser = argparse.ArgumentParser()
parser.add_argument("--topic", required=True, choices=RATE_TOPICS)
parser.add_argument("--send", action="store_true")
parser.add_argument("--speed", type=float, default=1000)
args = parser.parse_args()
if args.speed not in (500, 1000, 2000) or args.topic != f"gdelt-rate-{int(args.speed)}-v1":
    parser.error("Topic and replay speed must match")
print("Replay topic:", args.topic)
print("Replay speed:", args.speed)

if args.speed <= 0:
    parser.error("Speed must be positive")


def extract_domain(url):
    match = re.match(
        r"^https?://([^/:?#]+)",
        url.strip(),
        re.IGNORECASE
    )

    if not match:
        return None

    return re.sub(r"^www\.", "", match.group(1).lower())


def normalize_region(row):
    region = row[53]

    if (
        region == "IS"
        and re.match(r"^gaza( city)?,", row[52].lower())
        and row[56] == "31.4167"
        and row[57] == "34.3333"
    ):
        return "GZ"

    return region or None


def transform(row):
    return {
        "event_id": int(row[0]),
        "event_date": datetime.strptime(
            row[1], "%Y%m%d"
        ).date().isoformat(),

        "actor1": row[6] or None,
        "actor2": row[16] or None,
        "event_code": row[26],
        "quad_class": int(row[29]),
        "goldstein": float(row[30]),
        "avg_tone": float(row[34]),

        "location": row[52] or None,
        "region": row[53] or None,
        "normalized_region": normalize_region(row),

        "latitude": float(row[56]) if row[56] else None,
        "longitude": float(row[57]) if row[57] else None,

        "date_added": datetime.strptime(
            row[59], "%Y%m%d%H%M%S"
        ).replace(tzinfo=timezone.utc).isoformat(),

        "source_url": row[60],
        "source_domain": extract_domain(row[60])
    }


files = sorted(DATA_DIR.glob("*.CSV"))

if not files:
    raise FileNotFoundError("No GDELT files found")

events = []
invalid = 0

for file in files:
    with file.open(
        encoding="utf-8",
        newline=""
    ) as f:

        reader = csv.reader(
            f, delimiter="\t", quoting=csv.QUOTE_NONE
        )

        for row in reader:
            try:
                if len(row) != 61:
                    raise ValueError("Invalid column count")

                events.append(transform(row))

            except (ValueError, IndexError):
                invalid += 1

events.sort(key=lambda event: event["date_added"])

print("Files:", len(files))
print("Valid events:", len(events))
print("Invalid events:", invalid)

if not events:
    raise ValueError("No valid events found")

print("First timestamp:", events[0]["date_added"])
print("Last timestamp:", events[-1]["date_added"])

regions = Counter(
    event["normalized_region"] for event in events
)

print("GZ:", regions["GZ"])
print("WE:", regions["WE"])
print("IS:", regions["IS"])
print("Missing regions:", regions[None])

print("\nFirst JSON event:")
print(json.dumps(events[0], indent=2, ensure_ascii=False))

if not args.send:
    print("\nDry run completed. No messages sent.")
    raise SystemExit(0)

producer = KafkaProducer(
    bootstrap_servers=SERVER,
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(
        value, ensure_ascii=False
    ).encode("utf-8"),
    acks="all",
    linger_ms=10
)

first_time = datetime.fromisoformat(
    events[0]["date_added"]
)

started_utc = datetime.now(timezone.utc)
start = time.monotonic()
partitions = Counter()
pending = []
sent = 0


def confirm_messages():
    global sent

    for future in pending:
        result = future.get(timeout=60)
        partitions[result.partition] += 1
        sent += 1

    pending.clear()


try:
    for event in events:

        event_time = datetime.fromisoformat(
            event["date_added"]
        )

        target = (
            event_time - first_time
        ).total_seconds() / args.speed

        delay = target - (time.monotonic() - start)

        if delay > 0:
            time.sleep(delay)

        future = producer.send(
            args.topic,
            key=event["normalized_region"] or "UNKNOWN",
            value=event
        )

        pending.append(future)

        if len(pending) >= 500:
            confirm_messages()

            if sent % 5000 == 0:
                print("Confirmed messages:", sent)

    confirm_messages()

finally:
    producer.close()

print("\n--- REPLAY SUMMARY ---")
print("Confirmed messages:", sent)
elapsed = time.monotonic() - start
finished_utc = datetime.now(timezone.utc)
print("Started UTC:", started_utc.isoformat())
print("Finished UTC:", finished_utc.isoformat())
print("Elapsed seconds:", round(elapsed, 4))
print("Actual input rate (events/sec):", round(sent / elapsed, 4))

for partition in range(6):
    print(f"Partition {partition}: {partitions[partition]}")
