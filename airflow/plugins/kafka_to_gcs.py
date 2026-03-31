"""
Airflow Plugin: KafkaToGCSExporter
Reads a bounded window of Kafka messages (by timestamp) and writes
partitioned Parquet files to GCS. Used by the daily ETL DAG.
"""

import io
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Iterator

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer, KafkaError, TopicPartition
from google.cloud import storage

logger = logging.getLogger(__name__)


class KafkaToGCSExporter:
    """
    Reads messages from a Kafka topic produced in `date_str` (UTC)
    and writes them as Parquet to gs://{bucket}/{prefix}/part-*.parquet
    """

    BATCH_SIZE = 5_000   # rows per Parquet file

    def __init__(self, topic: str, bucket: str, prefix: str, date_str: str,
                 bootstrap_servers: str | None = None):
        self.topic    = topic
        self.bucket   = bucket
        self.prefix   = prefix
        self.date_str = date_str
        self.bs       = bootstrap_servers or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

        # Time window
        self.start_ts = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        self.end_ts   = self.start_ts + timedelta(days=1)

        self.gcs = storage.Client()
        self.bucket_obj = self.gcs.bucket(bucket)

    # Kafka helpers
    def _build_consumer(self) -> Consumer:
        return Consumer({
            "bootstrap.servers":  self.bs,
            "group.id":           f"gcs-exporter-{self.topic}-{self.date_str}",
            "auto.offset.reset":  "earliest",
            "enable.auto.commit": False,
            "isolation.level":    "read_committed",
            "fetch.min.bytes":    65536,
            "fetch.wait.max.ms":  2000,
        })

    def _seek_to_timestamp(self, consumer: Consumer) -> list[TopicPartition]:
        """Seek all partitions to the start of the target day."""
        metadata    = consumer.list_topics(self.topic, timeout=10)
        partitions  = [
            TopicPartition(self.topic, p)
            for p in metadata.topics[self.topic].partitions.keys()
        ]
        ts_ms = int(self.start_ts.timestamp() * 1000)
        offsets = consumer.offsets_for_times(
            [TopicPartition(self.topic, p.partition, ts_ms) for p in partitions],
            timeout=10,
        )
        # Filter out partitions with no data at that timestamp
        valid = [o for o in offsets if o.offset >= 0]
        consumer.assign(valid)
        return valid

    def _messages(self, consumer: Consumer) -> Iterator[dict]:
        """Yield decoded message dicts within the time window."""
        end_ts_ms = int(self.end_ts.timestamp() * 1000)
        while True:
            msg = consumer.poll(timeout=5.0)
            if msg is None:
                break
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(f"Kafka error: {msg.error()}")
            if msg.timestamp()[1] >= end_ts_ms:
                break
            try:
                yield json.loads(msg.value().decode("utf-8"))
            except json.JSONDecodeError:
                logger.warning(f"Skipping non-JSON message offset={msg.offset()}")

    # GCS helpers 
    def _write_parquet(self, rows: list[dict], part_num: int) -> str:
        """Serialize rows → Parquet bytes → GCS."""
        table = pa.Table.from_pylist(rows)
        buf   = io.BytesIO()
        pq.write_table(table, buf, compression="snappy")
        buf.seek(0)

        blob_path = f"{self.prefix}/part-{part_num:05d}.parquet"
        blob = self.bucket_obj.blob(blob_path)
        blob.upload_from_file(buf, content_type="application/octet-stream")
        logger.info(f"Wrote {len(rows):,} rows → gs://{self.bucket}/{blob_path}")
        return blob_path

    #  Main 
    def run(self) -> int:
        """Export and return total row count."""
        consumer = self._build_consumer()
        try:
            partitions = self._seek_to_timestamp(consumer)
            if not partitions:
                logger.warning(f"No data found for {self.topic} on {self.date_str}")
                return 0

            batch:     list[dict] = []
            total_rows = 0
            part_num   = 0

            for row in self._messages(consumer):
                batch.append(row)
                if len(batch) >= self.BATCH_SIZE:
                    self._write_parquet(batch, part_num)
                    total_rows += len(batch)
                    part_num   += 1
                    batch       = []

            if batch:   # flush remainder
                self._write_parquet(batch, part_num)
                total_rows += len(batch)

            logger.info(f"Export complete: {total_rows:,} rows from topic '{self.topic}'")
            return total_rows

        finally:
            consumer.close()
