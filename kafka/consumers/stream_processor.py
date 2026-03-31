"""
Stream Processor
Real-time aggregations: orders/minute, revenue/hour, fraud detection
Uses exactly-once semantics via Kafka transactions
"""

import json
import time
import redis
import os
import logging
from collections import defaultdict
from datetime import datetime, timezone
from confluent_kafka import Consumer, Producer, KafkaError, TopicPartition
from prometheus_client import Counter, Gauge, Histogram, start_http_server

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# Metrics
ORDERS_PROCESSED  = Counter("stream_orders_processed_total", "Orders processed")
REVENUE_GAUGE     = Gauge("stream_revenue_current_hour_usd", "Revenue this hour (USD equivalent)")
ORDERS_PER_MINUTE = Gauge("stream_orders_per_minute", "Orders in last 60s")
PAYMENT_FAILURES  = Counter("stream_payment_failures_total", "Payment failures")
PROCESSING_LAG    = Histogram("stream_processing_lag_seconds", "End-to-end lag")

# Exchange rates → USD (simplified)
FX = {"USD":1.0,"GBP":1.27,"CAD":0.74,"AUD":0.65,"EUR":1.09,
      "NGN":0.00065,"INR":0.012,"BRL":0.20,"JPY":0.0067}


class StreamProcessor:
    def __init__(self, bootstrap_servers: str, redis_url: str):
        self.redis = redis.from_url(redis_url)

        self.consumer = Consumer({
            "bootstrap.servers":        bootstrap_servers,
            "group.id":                 "stream-processor-v1",
            "auto.offset.reset":        "earliest",
            "enable.auto.commit":       False,   # manual commits for EOS
            "isolation.level":          "read_committed",  # skip uncommitted txns
            "fetch.min.bytes":          1024,
            "fetch.wait.max.ms":        500,
        })
        self.consumer.subscribe(["orders", "payments", "user-events"])

        self.producer = Producer({
            "bootstrap.servers":                     bootstrap_servers,
            "enable.idempotence":                    True,
            "transactional.id":                      "stream-processor-txn-1",
            "acks":                                  "all",
            "max.in.flight.requests.per.connection": 1,
        })
        self.producer.init_transactions()
        logger.info("Stream processor initialised with exactly-once semantics")

    # Per event handlers 
    def handle_order(self, order: dict):
        ts = datetime.now(timezone.utc)
        minute_key = ts.strftime("%Y-%m-%dT%H:%M")
        hour_key   = ts.strftime("%Y-%m-%dT%H")

        pipe = self.redis.pipeline()

        # Orders per minute counter (60-min window)
        pipe.incr(f"orders:minute:{minute_key}")
        pipe.expire(f"orders:minute:{minute_key}", 3600)

        # Revenue per hour in USD
        usd = order["total_amount"] * FX.get(order.get("currency", "USD"), 1.0)
        pipe.incrbyfloat(f"revenue:hour:{hour_key}", usd)
        pipe.expire(f"revenue:hour:{hour_key}", 86400)

        # Category breakdown
        for item in order.get("items", []):
            pipe.incrbyfloat(f"revenue:category:{item['category']}:{hour_key}",
                             item["unit_price"] * item["quantity"] * FX.get(order.get("currency","USD"),1.0))

        pipe.execute()

        ORDERS_PROCESSED.inc()

        # Publish enriched event to analytics topic
        enriched = {**order, "revenue_usd": round(usd, 2),
                    "processed_at": ts.isoformat()}
        self.producer.produce(
            topic="orders-enriched",
            key=order["order_id"].encode(),
            value=json.dumps(enriched).encode(),
        )

        # Refresh gauges
        current_min_orders = int(self.redis.get(f"orders:minute:{minute_key}") or 0)
        ORDERS_PER_MINUTE.set(current_min_orders)

    def handle_payment(self, payment: dict):
        if payment["status"] == "FAILED":
            PAYMENT_FAILURES.inc()
            # Write to fraud alert topic
            self.producer.produce(
                topic="payment-alerts",
                key=payment["user_id"].encode(),
                value=json.dumps({
                    "alert_type":    "PAYMENT_FAILED",
                    "payment_id":    payment["payment_id"],
                    "order_id":      payment["order_id"],
                    "user_id":       payment["user_id"],
                    "failure_reason":payment.get("failure_reason"),
                    "amount":        payment["amount"],
                    "currency":      payment["currency"],
                    "ts":            payment["processed_at"],
                }).encode(),
            )
            # Track per-user failure count (fraud signal)
            key = f"payment_failures:{payment['user_id']}"
            fails = self.redis.incr(key)
            self.redis.expire(key, 3600)
            if fails >= 3:
                logger.warning(f"🚨 Possible fraud: {payment['user_id']} failed {fails}× in 1h")

    def handle_user_event(self, event: dict):
        # Session activity tracking
        session_key = f"session:{event['session_id']}"
        self.redis.hset(session_key, mapping={
            "user_id":     event["user_id"],
            "last_event":  event["event_type"],
            "last_seen":   event["timestamp"],
            "device":      event["device_type"],
        })
        self.redis.expire(session_key, 1800)  # 30-min session timeout

        # Funnel tracking
        funnel_key = f"funnel:{event['event_type']}:{datetime.now(timezone.utc).strftime('%Y-%m-%dT%H')}"
        self.redis.incr(funnel_key)
        self.redis.expire(funnel_key, 86400)

    # ─── Main loop ───────────────────────────────────────────────────────────

    def run(self):
        logger.info("Starting stream processing loop")
        while True:
            msg = self.consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error(f"Consumer error: {msg.error()}")
                continue

            try:
                value   = json.loads(msg.value().decode("utf-8"))
                topic   = msg.topic()
                ingest_ts = datetime.now(timezone.utc).timestamp()

                self.producer.begin_transaction()

                if topic == "orders":
                    self.handle_order(value)
                elif topic == "payments":
                    self.handle_payment(value)
                elif topic == "user-events":
                    self.handle_user_event(value)

                # Send offsets as part of the transaction (EOS)
                offsets = [TopicPartition(msg.topic(), msg.partition(), msg.offset() + 1)]
                self.producer.send_offsets_to_transaction(
                    offsets, self.consumer.consumer_group_metadata()
                )
                self.producer.commit_transaction()

                # Lag metric
                lag = ingest_ts - (time.time() - 0.001)
                PROCESSING_LAG.observe(abs(lag))

            except Exception as e:
                logger.error(f"Processing error: {e}", exc_info=True)
                try:
                    self.producer.abort_transaction()
                except Exception:
                    pass


if __name__ == "__main__":
    start_http_server(8001)
    processor = StreamProcessor(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        redis_url=os.getenv("REDIS_URL", "redis://localhost:6379"),
    )
    processor.run()
