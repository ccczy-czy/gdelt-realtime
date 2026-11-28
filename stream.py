"""Read gdelt.events from Kafka and upsert each original record into MongoDB.

The Kafka value is the JSON object produced from one GDELT row. This job does
not declare a column list, so every field from ``gdelt.Search`` is stored.
"""

from __future__ import annotations

import json
import os

from pymongo import MongoClient, UpdateOne
from pymongo.errors import PyMongoError
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col

# Host defaults. The Spark container sets KAFKA_BOOTSTRAP=kafka:29092 and
# MONGO_URL=mongodb://mongo:27017 so it reaches the compose network names.
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "gdelt.events"
MONGO_URL = os.environ.get("MONGO_URL", "mongodb://localhost:27017")
CHECKPOINT = "checkpoints/gdelt"


def parse_event(payload: str) -> dict[str, str]:
    """Decode one Kafka value into the original string fields."""
    loaded = json.loads(payload)
    if not isinstance(loaded, dict):
        raise ValueError("event payload must be a JSON object")
    event: dict[str, str] = {}
    for key, value in loaded.items():
        if not isinstance(key, str) or key == "":
            raise ValueError("event field name must be a non-empty string")
        if isinstance(value, str):
            event[key] = value
        elif value is None:
            event[key] = ""
        else:
            event[key] = str(value)
    event_id = event.get("GLOBALEVENTID", "")
    if event_id == "":
        raise ValueError("event is missing GLOBALEVENTID")
    return event


def load_events(payloads: list[str]) -> list[dict[str, str]]:
    """Parse a micro-batch, skipping records that are not usable events."""
    events: list[dict[str, str]] = []
    for payload in payloads:
        try:
            events.append(parse_event(payload))
        except (json.JSONDecodeError, ValueError) as error:
            print(f"skipped event: {error}")
    return events


def write_batch(batch_df: DataFrame, batch_id: int) -> None:
    """Placeholder transform: keep each original record and upsert on GLOBALEVENTID."""
    payloads: list[str] = []
    for row in batch_df.collect():
        payload = row["payload"]
        if isinstance(payload, str) and payload != "":
            payloads.append(payload)
    events = load_events(payloads)
    if not events:
        print(f"batch {batch_id}: nothing to write")
        return
    client: MongoClient[dict[str, str]] = MongoClient(MONGO_URL)
    try:
        result = client.gdelt.events.bulk_write(
            [
                UpdateOne({"_id": event["GLOBALEVENTID"]}, {"$set": event}, upsert=True)
                for event in events
            ],
            ordered=False,
        )
    except PyMongoError as error:
        raise RuntimeError(f"MongoDB upsert failed: {error}") from error
    finally:
        client.close()
    print(
        f"batch {batch_id}: upserted {result.upserted_count} "
        f"modified {result.modified_count} matched {result.matched_count}"
    )


def main() -> None:
    """Stream the topic and write each micro-batch to MongoDB."""
    spark = (
        SparkSession.builder.appName("gdelt-events")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )
    events = raw.select(col("value").cast("string").alias("payload"))
    query = (
        events.writeStream.foreachBatch(write_batch)
        .option("checkpointLocation", CHECKPOINT)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
