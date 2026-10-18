"""Replay PaySim into Kafka, keyed by receiving account, with step mapped to event time."""
import csv
import json
import os
import time
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
TOPIC = os.environ["KAFKA_TOPIC_TRANSACTIONS"]
CSV_PATH = os.environ["PAYSIM_CSV"]
BASE_TIME = datetime.fromisoformat(os.environ["PAYSIM_EVENT_TIME_BASE"])
SECONDS_PER_STEP = float(os.environ.get("PAYSIM_REPLAY_SECONDS_PER_STEP") or 1)
MAX_STEPS = int(os.environ.get("PAYSIM_REPLAY_MAX_STEPS") or 0)  # 0 = all steps

FLOAT_COLS = ["amount", "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest"]
INT_COLS = ["step", "isFraud", "isFlaggedFraud"]

producer = Producer({
    "bootstrap.servers": BOOTSTRAP,
    "acks": "all",                # broker confirms every write
    "enable.idempotence": True,   # retries never create duplicates
    "linger.ms": 50,              # batch messages for throughput
    "compression.type": "lz4",
})

failed = 0


def on_delivery(err, msg):
    global failed
    if err is not None:
        failed += 1


def event_time_for(step: int) -> str:
    # PaySim step 1 = first simulated hour; no finer timing exists in the data
    return (BASE_TIME + timedelta(hours=step - 1)).isoformat()


def send(key: str, value: dict) -> None:
    while True:
        try:
            producer.produce(TOPIC, key=key.encode(), value=json.dumps(value).encode(),
                             on_delivery=on_delivery)
            producer.poll(0)
            return
        except BufferError:
            producer.poll(1)  # local queue full: let it drain, then retry


def main() -> None:
    sent, current_step, step_started = 0, None, time.monotonic()
    with open(CSV_PATH, newline="") as f:
        for row in csv.DictReader(f):
            step = int(row["step"])
            if MAX_STEPS and step > MAX_STEPS:
                break
            if step != current_step:
                if current_step is not None:
                    # pace the replay: wait out the rest of this simulated hour
                    elapsed = time.monotonic() - step_started
                    time.sleep(max(0.0, SECONDS_PER_STEP - elapsed))
                    print(f"step {current_step} done, {sent:,} messages sent")
                current_step, step_started = step, time.monotonic()

            value = {c: float(row[c]) for c in FLOAT_COLS}
            value.update({c: int(row[c]) for c in INT_COLS})
            value.update(type=row["type"], nameOrig=row["nameOrig"], nameDest=row["nameDest"])
            value["event_time"] = event_time_for(step)
            value["produced_at"] = datetime.now(timezone.utc).isoformat()

            send(row["nameDest"], value)
            sent += 1

    producer.flush()
    print(f"finished: {sent:,} sent, {failed} failed")


if __name__ == "__main__":
    main()