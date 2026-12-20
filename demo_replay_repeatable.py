"""Replay the original 810-record sample into an isolated demo run."""
import argparse
import csv
import json
import os
import re
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA_FILE = ROOT / "data/demo/20261217/20261217120000.export.CSV"
SERVER = "127.0.0.1:9092"
RUN_PATTERN = re.compile(r"r[0-9a-f]{16}")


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


def replay(args, TOPIC, PROGRESS):
    events = []
    invalid = 0

    with DATA_FILE.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(
            f,
            delimiter="\t",
            quoting=csv.QUOTE_NONE
        )

        for row in reader:
            try:
                if len(row) != 61:
                    raise ValueError("Invalid columns")

                event = transform(row)
                json.dumps(event, allow_nan=False)
                events.append(event)

            except (ValueError, IndexError):
                invalid += 1


    events.sort(key=lambda event: event["date_added"])

    print("Topic:", TOPIC)
    print("Valid events:", len(events))
    print("Invalid events:", invalid)

    if len(events) != 810 or invalid != 0 or len({e["event_id"] for e in events}) != 810:
        raise RuntimeError("Expected exactly 810 valid, unique source records")

    print("Unique event IDs:", len({e["event_id"] for e in events}))
    print("Target rate:", args.rate, "events/sec")

    if not args.send:
        print("Dry run completed. No messages sent.")
        return 0

    if PROGRESS.exists():
        raise RuntimeError("Demo already attempted. Use a new run.")

    from kafka import KafkaProducer, KafkaConsumer, TopicPartition

    consumer = KafkaConsumer(
        bootstrap_servers=SERVER,
        group_id=None,
        enable_auto_commit=False
    )

    try:
        partitions = consumer.partitions_for_topic(TOPIC)

        if not partitions:
            raise RuntimeError("Demo topic not found")

        offsets = consumer.end_offsets([
            TopicPartition(TOPIC, p) for p in partitions
        ])

        if any(offset != 0 for offset in offsets.values()):
            raise RuntimeError("Demo topic is not empty")

    finally:
        consumer.close()


    producer = KafkaProducer(
        bootstrap_servers=SERVER,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value, ensure_ascii=False, allow_nan=False
        ).encode("utf-8"),
        acks="all"
    )

    PROGRESS.parent.mkdir(parents=True, exist_ok=True)

    sent = 0
    started = time.monotonic()

    try:
        with PROGRESS.open("x", encoding="utf-8") as log:

            for event in events:

                key = event["normalized_region"] or "UNKNOWN"

                result = producer.send(
                    TOPIC,
                    key=key,
                    value=event
                ).get(timeout=60)

                sent += 1

                progress = {
                    "sent": sent,
                    "partition": result.partition,
                    "offset": result.offset,
                    "timestamp": datetime.now(
                        timezone.utc
                    ).isoformat()
                }

                log.write(json.dumps(progress) + "\n")
                log.flush()

                if sent % 50 == 0:
                    print("Confirmed messages:", sent, flush=True)

                time.sleep(1 / args.rate)

    finally:
        producer.close()

    print("Total confirmed:", sent)
    print("Elapsed seconds:", round(time.monotonic() - started, 2))
    return 0


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--send", action="store_true")
    parser.add_argument("--rate", type=int, default=10)
    args = parser.parse_args()
    if not RUN_PATTERN.fullmatch(args.run_id) or args.rate <= 0:
        parser.error("Invalid run ID or rate")
    topic = f"gdelt-demo-20261217-{args.run_id}"
    run_dir = ROOT / f"results/demo_ingestion_20261217_{args.run_id}"
    progress = run_dir / "producer_progress.jsonl"
    if not args.send:
        return replay(args, topic, progress)
    if not (run_dir / "prepared").is_file():
        parser.error("Run not prepared by the dashboard")
    # Exclusive attempt lock: never send the same run again.
    with (run_dir / "producer_attempt.txt").open("x", encoding="utf-8") as attempt:
        attempt.write(str(os.getpid()))
    result = {"state": "failed"}
    try:
        code = replay(args, topic, progress)
        result["state"] = "completed"
        return code
    except BaseException as exc:
        result["error"] = str(exc) or type(exc).__name__
        raise
    finally:
        temp = run_dir / "producer_result.tmp"
        temp.write_text(json.dumps(result), encoding="utf-8")
        os.replace(temp, run_dir / "producer_result.json")


if __name__ == "__main__":
    raise SystemExit(main())
