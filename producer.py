"""Poll the latest GDELT 2.0 events interval and publish one Kafka message per event."""

import json
import math
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import gdelt
import pandas as pd
from kafka import KafkaProducer

BOOTSTRAP = "localhost:9092"
TOPIC = "gdelt.events"
STATE_PATH = Path("state/last_date_added.txt")
REQUIRED_COLUMNS = ("GLOBALEVENTID", "DATEADDED")


def cell_to_text(value: object) -> str:
    """Render one GDELT cell as text, preserving integer ids that pandas stored as floats."""
    if value is None:
        return ""
    if isinstance(value, float) and math.isnan(value):
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if value.is_integer():
            return str(int(value))
        return str(value)
    text = str(value).strip()
    if text in ("nan", "None", "NaT", "<NA>"):
        return ""
    return text


def require_columns(frame: pd.DataFrame) -> None:
    """Fail when the events frame is missing an id or a batch timestamp."""
    missing = [name for name in REQUIRED_COLUMNS if name not in frame.columns]
    if missing:
        joined = ", ".join(missing)
        raise RuntimeError(f"GDELT frame is missing columns: {joined}")


def search_date() -> str:
    """Return the calendar day gdeltPyR will accept for a latest-interval pull."""
    utc_day = datetime.now(timezone.utc).date()
    local_day = datetime.now().astimezone().date()
    day = utc_day if utc_day <= local_day else local_day
    return day.strftime("%Y %b %d")


def latest_events() -> pd.DataFrame:
    """Download the current day's latest 15-minute events file."""
    client = gdelt.gdelt(version=2)
    today = search_date()
    frame = client.Search(today, table="events", coverage=False)
    if not isinstance(frame, pd.DataFrame):
        raise RuntimeError("gdelt.Search did not return a DataFrame")
    require_columns(frame)
    text_frame = frame.copy()
    for column in text_frame.columns:
        text_frame[column] = text_frame[column].map(cell_to_text)
    return text_frame


def seconds_until_next_slot() -> float:
    """Return seconds until the next HH:05, HH:20, HH:35, or HH:50 UTC.

    GDELT publishes on the quarter hour, and the file appears a few minutes
    later. These slots read that file before the next one replaces it.
    """
    now = datetime.now(timezone.utc)
    for minute in (5, 20, 35, 50, 65):
        slot = now.replace(minute=0, second=0, microsecond=0) + timedelta(minutes=minute)
        if slot > now:
            return (slot - now).total_seconds()
    return 60.0


def read_seen_batch() -> str:
    """Return the DATEADDED value already published, or an empty string."""
    if not STATE_PATH.exists():
        return ""
    return STATE_PATH.read_text(encoding="utf-8").strip()


def write_seen_batch(batch_id: str) -> None:
    """Persist the published DATEADDED so a restart does not resend the slice."""
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    temporary = STATE_PATH.with_suffix(".tmp")
    temporary.write_text(batch_id, encoding="utf-8")
    temporary.replace(STATE_PATH)


def batch_id_for(frame: pd.DataFrame) -> str:
    """Return the latest non-empty DATEADDED in the frame."""
    added = [value for value in frame["DATEADDED"].tolist() if isinstance(value, str) and value != ""]
    if not added:
        return ""
    return max(added)


def publish_frame(producer: KafkaProducer, frame: pd.DataFrame, batch_id: str) -> int:
    """Send every row whose GLOBALEVENTID is present. Returns the send count."""
    sent = 0
    for record in frame.to_dict(orient="records"):
        if not isinstance(record, dict):
            continue
        event = {str(key): cell_to_text(value) for key, value in record.items()}
        event_id = event.get("GLOBALEVENTID", "")
        if event_id == "":
            continue
        producer.send(TOPIC, key=event_id, value=event)
        sent += 1
    producer.flush()
    write_seen_batch(batch_id)
    return sent


def publish_latest(producer: KafkaProducer) -> None:
    """Fetch the current slice and publish it when DATEADDED has changed."""
    frame = latest_events()
    batch_id = batch_id_for(frame)
    if batch_id == "":
        print("latest events slice has no DATEADDED; skipping")
        return
    if batch_id == read_seen_batch():
        print(f"DATEADDED {batch_id} already published; skipping")
        return
    sent = publish_frame(producer, frame, batch_id)
    print(f"published {sent} events for DATEADDED {batch_id}")


def build_producer() -> KafkaProducer:
    """Open a producer that writes JSON values and string keys."""
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
        retries=5,
    )


def main() -> None:
    """Poll immediately, then on each post-quarter-hour slot."""
    producer = build_producer()
    try:
        while True:
            try:
                publish_latest(producer)
            except (KeyboardInterrupt, SystemExit):
                raise
            except Exception as error:
                print(f"poll failed: {type(error).__name__}: {error}")
            time.sleep(seconds_until_next_slot())
    finally:
        producer.close()


if __name__ == "__main__":
    main()
