import json
import os
import subprocess
from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parent.parent

RUN_DIR = ROOT / "results/demo_ingestion_20261217_v1"

PRODUCER_LOG = RUN_DIR / "producer_progress.jsonl"
SPARK_LOG = RUN_DIR / "spark_progress.jsonl"
CONSOLE_LOG = RUN_DIR / "producer_console.txt"

COLLECTION = "demo_raw_events_20261217_v1"
TOPIC = "gdelt-demo-20261217-v1"

TOTAL = 810


def read_jsonl(path):

    if not path.exists():
        return []

    rows = []

    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            continue

    return rows


@st.fragment(run_every="2s")
def show_demo(client):

    st.header("Live Data Pipeline Demo")

    st.caption(
        "Historical GDELT replay — actual ingestion and storage"
    )

    st.info(
        "GDELT CSV → Python Producer → Kafka → Spark → MongoDB"
    )

    st.write("Source: GDELT 2.0 — 17 December 2026")
    st.write("Kafka topic:", TOPIC)
    st.write("MongoDB collection:", COLLECTION)

    try:
        producer = read_jsonl(PRODUCER_LOG)
        batches = read_jsonl(SPARK_LOG)

        unique_batches = {
            row["batch_id"]: row for row in batches
        }

        sent = max(
            (row["sent"] for row in producer),
            default=0
        )

        processed = sum(
            row["completed_rows"]
            for row in unique_batches.values()
        )

        collection = client["escalalert"][COLLECTION]

        stored = collection.count_documents({})

    except Exception as exc:
        st.error(f"Monitoring failed: {exc}")
        return

    python = (
        Path(os.environ.get("LOCALAPPDATA", ""))
        / "Programs/Python/Python312/python.exe"
    )

    script = ROOT / "demo_replay_producer.py"

    attempted = (
        CONSOLE_LOG.exists()
        or PRODUCER_LOG.exists()
        or sent > 0
        or stored > 0
        or processed > 0
    )

    st.caption(
        "Start the Spark consumer before starting the replay."
    )

    if st.button(
        "Start Replay",
        type="primary",
        disabled=attempted or not python.is_file()
    ):

        try:
            RUN_DIR.mkdir(parents=True, exist_ok=True)

            with CONSOLE_LOG.open("xb") as output:

                process = subprocess.Popen(
                    [
                        str(python),
                        "-u",
                        str(script),
                        "--send",
                        "--rate",
                        "10"
                    ],
                    cwd=str(ROOT),
                    stdout=output,
                    stderr=subprocess.STDOUT,
                    creationflags=getattr(
                        subprocess,
                        "CREATE_NO_WINDOW",
                        0
                    )
                )

            st.session_state["demo_process"] = process

            st.success("Producer started.")

        except Exception as exc:
            st.error(f"Could not start producer: {exc}")

    process = st.session_state.get("demo_process")

    if process is not None:
        exit_code = process.poll()

        if exit_code not in (None, 0):
            st.error(
                f"Producer stopped with exit code {exit_code}. "
                "Check the producer log."
            )

    st.divider()

    c1, c2, c3, c4 = st.columns(4)

    c1.metric("Source records", TOTAL)
    c2.metric("Kafka confirmed", sent)
    c3.metric("Spark completed", processed)
    c4.metric("MongoDB stored", stored)

    st.progress(
        min(stored / TOTAL, 1.0),
        text=f"Storage progress: {stored}/{TOTAL}"
    )

    if sent == processed == stored == TOTAL:
        st.success("Replay completed successfully.")
    elif max(sent, processed, stored) > TOTAL:
        st.warning("Unexpected record count. Check the demo.")
    elif attempted or sent > 0:
        st.info("Replay started — monitoring progress.")
    else:
        st.info("Ready. Waiting for replay.")

    st.caption(
        "Kafka count uses producer acknowledgments. "
        "Spark count covers successfully written batches. "
        "MongoDB count is queried directly."
    )

    st.divider()

    st.subheader("Spark micro-batches")

    if unique_batches:

        batch_df = pd.DataFrame(
            list(unique_batches.values())
        ).sort_values("batch_id")

        st.dataframe(batch_df, hide_index=True)

        st.bar_chart(
            batch_df.set_index("batch_id")["completed_rows"]
        )

    else:
        st.caption("Waiting for the first micro-batch.")

    st.divider()

    st.subheader("Latest stored documents")

    documents = list(
        collection.find(
            {},
            {
                "_id": 0,
                "event_id": 1,
                "normalized_region": 1,
                "quad_class": 1,
                "source_domain": 1,
                "kafka_key": 1,
                "kafka_partition": 1,
                "kafka_offset": 1,
                "batch_id": 1,
                "ingested_at": 1,
                "raw_json": 1
            }
        )
        .sort([("ingested_at", -1), ("_id", -1)])
        .limit(15)
    )

    if documents:

        df = pd.DataFrame(documents)

        st.dataframe(
            df.drop(columns=["raw_json"], errors="ignore"),
            hide_index=True
        )

        st.subheader("Actual Kafka message")

        latest = documents[0]
        value = latest.get("raw_json")

        try:
            value = json.loads(value)
        except (TypeError, ValueError):
            pass

        st.json({
            "key": latest.get("kafka_key"),
            "partition": latest.get("kafka_partition"),
            "offset": latest.get("kafka_offset"),
            "value": value
        })

    else:
        st.caption("No documents stored yet.")

    with st.expander("Producer execution log"):

        if CONSOLE_LOG.exists():
            st.code(
                CONSOLE_LOG.read_text(
                    encoding="utf-8",
                    errors="replace"
                )[-5000:]
            )
        else:
            st.caption("Producer has not started.")