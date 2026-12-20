"""Repeatable, isolated GDELT ingestion demo for EscalAlert."""
import json
import os
import re
import subprocess
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parent.parent
CONTROL = ROOT / "results/demo_control_repeatable"
CURRENT = CONTROL / "current_run.txt"
TOTAL = 810
RUN_RE = re.compile(r"r[0-9a-f]{16}")


def run_dir(run_id):
    return ROOT / f"results/demo_ingestion_20261217_{run_id}"


def collection_name(run_id):
    return f"demo_raw_events_20261217_{run_id}"


def topic_name(run_id):
    return f"gdelt-demo-20261217-{run_id}"


def read_json(path):
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        return {}


def read_jsonl(path):
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        return []
    rows = []
    for line in lines:
        try:
            row = json.loads(line)
            if isinstance(row, dict):
                rows.append(row)
        except json.JSONDecodeError:
            continue
    return rows


def current_run():
    try:
        value = CURRENT.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return "v1"
    if not RUN_RE.fullmatch(value):
        raise ValueError("Invalid current demo run file")
    return value


def atomic_text(path, text):
    temp = path.with_name(path.name + "." + uuid.uuid4().hex + ".tmp")
    try:
        temp.write_text(text, encoding="utf-8")
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


@contextmanager
def action_lock():
    CONTROL.mkdir(parents=True, exist_ok=True)
    lock = CONTROL / "dashboard_action.lock"
    with lock.open("x", encoding="utf-8") as f:
        f.write(str(os.getpid()))
    try:
        yield
    finally:
        lock.unlink(missing_ok=True)


def worker_status():
    value = read_json(CONTROL / "worker.json")
    try:
        age = time.time() - float(value["updated_ms"]) / 1000
        fresh = -5 <= age <= 30
    except (KeyError, ValueError, TypeError):
        fresh = False
    return value, fresh and value.get("state") != "stopped"


def metrics(client, run_id):
    folder = run_dir(run_id)
    producer = read_jsonl(folder / "producer_progress.jsonl")
    unique_batches = {row["batch_id"]: row for row in read_jsonl(folder / "spark_progress.jsonl")}
    sent = max((int(row["sent"]) for row in producer), default=0)
    processed = sum(int(row["completed_rows"]) for row in unique_batches.values())
    collection = client["escalalert"][collection_name(run_id)]
    stored = collection.count_documents({})
    attempted = any((folder / name).exists() for name in (
        "producer_console.txt", "producer_attempt.txt", "producer_progress.jsonl"
    )) or max(sent, processed, stored) > 0
    result = read_json(folder / "producer_result.json")
    completed = sent == processed == stored == TOTAL
    return dict(sent=sent, processed=processed, stored=stored, batches=unique_batches,
                collection=collection, attempted=attempted, result=result, completed=completed)


def safe_to_switch(run_id, data, worker, online):
    if run_id == "v1":
        return True  # archived original demo, never start its producer again
    if not data["attempted"]:
        return True
    result = data["result"].get("state")
    # Wait for the producer's terminal result (durable even after dashboard restart).
    if result == "failed":
        return True
    if result == "completed":
        return data["completed"] or (
            online and worker.get("run_id") == run_id and worker.get("state") == "failed"
        )
    return False


def create_run(client):
    run_id = "r" + uuid.uuid4().hex[:16]
    folder = run_dir(run_id)
    folder.mkdir(parents=True, exist_ok=False)
    if (ROOT / f"checkpoints/demo_ingestion_20261217_{run_id}").exists():
        raise RuntimeError("Checkpoint collision")
    if collection_name(run_id) in client["escalalert"].list_collection_names():
        raise RuntimeError("Collection collision")
    topic = topic_name(run_id)
    prefix = ["docker", "exec", "escalalert-kafka", "/opt/kafka/bin/"]
    created = subprocess.run(
        prefix[:-1] + [prefix[-1] + "kafka-topics.sh", "--bootstrap-server", "localhost:9092",
                       "--create", "--topic", topic, "--partitions", "6", "--replication-factor", "1"],
        capture_output=True, text=True, timeout=60, cwd=str(ROOT)
    )
    if created.returncode != 0:
        raise RuntimeError((created.stderr + created.stdout).strip())
    offsets = subprocess.run(
        prefix[:-1] + [prefix[-1] + "kafka-get-offsets.sh", "--bootstrap-server", "localhost:9092",
                       "--topic", topic],
        capture_output=True, text=True, timeout=60, cwd=str(ROOT)
    )
    expected = {f"{topic}:{p}:0" for p in range(6)}
    found = {line.strip() for line in offsets.stdout.splitlines()
             if line.startswith(topic + ":")}
    if offsets.returncode != 0 or found != expected:
        raise RuntimeError("New Kafka topic was not verified empty")
    (folder / "prepared").touch(exist_ok=False)
    atomic_text(CURRENT, run_id + "\n")
    return run_id


def launch_producer(python, run_id):
    folder = run_dir(run_id)
    console = folder / "producer_console.txt"
    with console.open("xb") as output:
        try:
            process = subprocess.Popen(
                [str(python), "-u", str(ROOT / "demo_replay_repeatable.py"),
                 "--run-id", run_id, "--send", "--rate", "10"],
                cwd=str(ROOT), stdout=output, stderr=subprocess.STDOUT,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)
            )
        except Exception as exc:
            atomic_text(folder / "producer_result.json",
                        json.dumps({"state": "failed", "error": str(exc)}))
            raise
    return process


def history(current):
    old = ["v1"]
    for path in (ROOT / "results").glob("demo_ingestion_20261217_r*"):
        run_id = path.name.removeprefix("demo_ingestion_20261217_")
        if RUN_RE.fullmatch(run_id) and (path / "prepared").is_file():
            old.append(run_id)
    return [current] + sorted(set(old) - {current}, reverse=True)


@st.fragment(run_every="2s")
def show_demo(client):
    st.header("Live Data Pipeline Demo")
    st.caption("Historical GDELT replay — actual ingestion and storage")
    st.info("GDELT CSV → Python Producer → Kafka → Spark → MongoDB")
    st.write("Source: GDELT 2.0 — 17 December 2026")
    try:
        current = current_run()
        worker, online = worker_status()
        current_data = metrics(client, current)
    except Exception as exc:
        st.error(f"Monitoring failed: {exc}")
        return

    python = (Path(os.environ.get("LOCALAPPDATA", "")) /
              "Programs/Python/Python312/python.exe")
    worker_ready = (online and worker.get("run_id") == current
                    and worker.get("state") == "ready")
    st.write("Active run:", current if current != "v1" else "v1 (archived)")
    if not online:
        st.warning("Spark worker is offline. Start RepeatableDemo.serve(spark) in Spark Shell.")
    elif worker.get("state") == "failed":
        st.error(f"Spark worker: {worker.get('message', 'Query failed')}")
    elif current == "v1":
        st.info("Original demo archived. Click New Demo to prepare another run.")
    elif worker_ready:
        st.success("Spark ready for this run.")
    else:
        st.info("Spark is preparing the selected run. Please wait.")

    start, new, refresh = st.columns(3)
    if new.button("New Demo", disabled=not online or not safe_to_switch(
            current, current_data, worker, online), use_container_width=True):
        try:
            with action_lock():
                actual = current_run()
                status, alive = worker_status()
                if actual != current or not alive or not safe_to_switch(
                        actual, metrics(client, actual), status, alive):
                    raise RuntimeError("Run state changed; refresh and try again")
                create_run(client)
            st.rerun()
        except Exception as exc:
            st.error(f"Could not create a new demo: {exc}")

    if start.button("Start Replay", type="primary", use_container_width=True,
                    disabled=(current == "v1" or not worker_ready
                              or current_data["attempted"] or not python.is_file())):
        try:
            with action_lock():
                status, alive = worker_status()
                if (current_run() != current or not alive
                        or status.get("run_id") != current or status.get("state") != "ready"
                        or metrics(client, current)["attempted"]):
                    raise RuntimeError("Run state changed; refresh and try again")
                process = launch_producer(python, current)
            st.session_state["repeatable_producer"] = (current, process)
            st.rerun()
        except Exception as exc:
            st.error(f"Could not start producer: {exc}")
    if refresh.button("Refresh", use_container_width=True):
        st.rerun()

    # Store no progress in session: on restart, read durable logs and MongoDB again.
    process_info = st.session_state.get("repeatable_producer")
    if process_info and process_info[0] == current:
        exit_code = process_info[1].poll()
        if exit_code is not None and not current_data["result"]:
            # Only the owner of this exact process can confirm it exited.
            with action_lock():
                if not (run_dir(current) / "producer_result.json").exists():
                    atomic_text(run_dir(current) / "producer_result.json", json.dumps(
                        {"state": "failed", "error": f"Producer exited without result ({exit_code})"}))
            st.session_state.pop("repeatable_producer", None)
            st.rerun()
    if not python.is_file():
        st.warning(f"Producer Python not found: {python}")

    viewed = st.selectbox("View demo run", history(current),
                          key=f"repeatable_view_{current}")
    try:
        data = current_data if viewed == current else metrics(client, viewed)
    except Exception as exc:
        st.error(f"Could not read run: {exc}")
        return
    sent, processed, stored = data["sent"], data["processed"], data["stored"]
    unique_batches = data["batches"]
    collection = data["collection"]
    console = run_dir(viewed) / "producer_console.txt"
    st.write("Kafka topic:", topic_name(viewed))
    st.write("MongoDB collection:", collection_name(viewed))
    st.divider()
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Source records", TOTAL)
    c2.metric("Kafka confirmed", sent)
    c3.metric("Spark completed", processed)
    c4.metric("MongoDB stored", stored)
    st.progress(min(stored / TOTAL, 1.0), text=f"Storage progress: {stored}/{TOTAL}")
    if data["completed"]:
        st.success("Replay completed successfully.")
    elif data["result"].get("state") == "failed":
        st.error(f"Producer failed: {data['result'].get('error', 'Check log')}")
    elif max(sent, processed, stored) > TOTAL:
        st.warning("Unexpected record count. Check the demo.")
    elif data["attempted"]:
        st.info("Replay started — monitoring progress.")
    else:
        st.info("Waiting for replay.")
    st.caption("Kafka count uses producer acknowledgments. Spark count covers successfully written batches. MongoDB count is queried directly.")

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

        if console.exists():
            st.code(
                console.read_text(
                    encoding="utf-8",
                    errors="replace"
                )[-5000:]
            )
        else:
            st.caption("Producer has not started.")
