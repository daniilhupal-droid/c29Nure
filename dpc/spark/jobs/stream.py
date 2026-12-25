"""Streaming job (DPC ЛР5): impressions and clicks per campaign in fixed 10-minute windows.

Source: Kafka topic `impressions`, events {event_id, campaign_id, kind, event_time (UTC, ISO 8601 Z)}.
  - event time, not arrival time; window [start, start+10 min): an event exactly on the boundary
    belongs to the next window (Spark's window() works this way);
  - watermark WATERMARK_MINUTES (default 20) behind the newest event time: the SDK sends batches
    1-15 min late, so every such event is still counted; a window is emitted ONCE, when the
    watermark passes its end (output mode append) - GET /v1/panel shows only finalized windows;
  - duplicates by event_id are dropped within the watermark (dropDuplicatesWithinWatermark);
  - write: foreachBatch upserts by (campaign_id, window_start) in one transaction. If the job
    dies after writing and before the checkpoint commit, Spark replays the same micro-batch with
    the same windows and counts - the upsert writes the same values again: no double counting.
  - checkpoint /data/checkpoints/stream: after `docker compose kill stream` the job resumes from it.
"""

import os
from datetime import UTC, datetime

import psycopg
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

CHECKPOINT = os.environ.get("CHECKPOINT", "/data/checkpoints/stream")
WATERMARK = f"{os.environ.get('WATERMARK_MINUTES', '20')} minutes"

SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("campaign_id", StringType()),
        StructField("kind", StringType()),
        StructField("event_time", StringType()),
    ]
)

UPSERT = """
INSERT INTO panel_window (campaign_id, window_start, window_end, impressions, clicks, batch_id, written_at)
VALUES (%s, %s, %s, %s, %s, %s, now())
ON CONFLICT (campaign_id, window_start) DO UPDATE SET
    window_end = EXCLUDED.window_end, impressions = EXCLUDED.impressions, clicks = EXCLUDED.clicks,
    batch_id = EXCLUDED.batch_id, written_at = now()
"""


def write_batch(batch: DataFrame, batch_id: int) -> None:
    rows = batch.collect()  # finalized windows only: a few rows per batch
    utc = lambda moment: moment.replace(tzinfo=UTC) if moment.tzinfo is None else moment  # noqa: E731
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn, conn.transaction():
        for row in rows:
            conn.execute(
                UPSERT,
                (row.campaign_id, utc(row.window_start), utc(row.window_end), row.impressions, row.clicks, batch_id),
            )
    print(f"{datetime.now(UTC).isoformat()} batch {batch_id}: {len(rows)} finalized windows", flush=True)


def main() -> None:
    spark = (
        SparkSession.builder.appName("c29-stream")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("STREAM_PARTITIONS", "4"))
        .getOrCreate()
    )

    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
        .option("subscribe", os.environ.get("EVENTS_TOPIC", "impressions"))
        .option("startingOffsets", "earliest")
    )
    if limit := os.environ.get("MAX_OFFSETS_PER_TRIGGER"):  # small batches: the kill test (O5.4) has time
        source = source.option("maxOffsetsPerTrigger", limit)
    events = (
        source.load()
        .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
    )

    windows = (
        events.withWatermark("event_time", WATERMARK)
        .dropDuplicatesWithinWatermark(["event_id"])
        .filter(F.col("kind").isin("impression", "click"))
        .groupBy(F.window("event_time", "10 minutes"), "campaign_id")
        .agg(
            F.sum(F.when(F.col("kind") == "impression", 1).otherwise(0)).cast("long").alias("impressions"),
            F.sum(F.when(F.col("kind") == "click", 1).otherwise(0)).cast("long").alias("clicks"),
        )
        .select(
            "campaign_id",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "impressions",
            "clicks",
        )
    )

    query = (
        windows.writeStream.outputMode("append")
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime=os.environ.get("TRIGGER", "5 seconds"))
        .foreachBatch(write_batch)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
