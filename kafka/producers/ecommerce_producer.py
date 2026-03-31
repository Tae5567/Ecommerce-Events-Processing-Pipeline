"""
E-commerce Event Producer
Simulates real-time order, payment and user events with exactly-once semantics
"""

import json
import random
import time
import uuid
from datetime import datetime, timezone
from confluent_kafka import Producer
from prometheus_client import Counter, Histogram, start_http_server
import logging
import os

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# Prometheus Metrics 
MESSAGES_PRODUCED = Counter("kafka_messages_produced_total",
                             "Total messages produced", ["topic"])
PRODUCE_LATENCY   = Histogram("kafka_produce_latency_seconds",
                               "Time to produce a message", ["topic"])
PRODUCE_ERRORS    = Counter("kafka_produce_errors_total",
                             "Total produce errors", ["topic"])

# Reference Data 
PRODUCTS = [
    ("P001", "Wireless Headphones", "Electronics", 89.99),
    ("P002", "Running Shoes",       "Sports",      65.00),
    ("P003", "Coffee Maker",        "Kitchen",     45.50),
    ("P004", "Yoga Mat",            "Sports",      25.00),
    ("P005", "Laptop Stand",        "Electronics", 35.99),
    ("P006", "Water Bottle",        "Sports",      18.00),
    ("P007", "Desk Lamp",           "Home",        22.50),
    ("P008", "Phone Case",          "Electronics", 12.99),
    ("P009", "Backpack",            "Travel",      55.00),
    ("P010", "Sunglasses",          "Fashion",     40.00),
]
COUNTRIES       = ["US", "GB", "CA", "AU", "DE", "FR", "NG", "IN", "BR", "JP"]
CURRENCY_MAP    = {"US":"USD","GB":"GBP","CA":"CAD","AU":"AUD",
                   "DE":"EUR","FR":"EUR","NG":"NGN","IN":"INR","BR":"BRL","JP":"JPY"}
PAYMENT_METHODS = ["credit_card","debit_card","paypal","apple_pay","google_pay"]
GATEWAYS        = ["stripe","paypal","adyen","braintree"]
DEVICES         = ["mobile","desktop","tablet"]
EVENT_TYPES     = ["PAGE_VIEW","PAGE_VIEW","PRODUCT_VIEW","PRODUCT_VIEW",
                   "ADD_TO_CART","SEARCH","LOGIN","CHECKOUT_START"]


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# Event Factories 

def make_order(user_id: str, session_id: str) -> dict:
    country  = random.choice(COUNTRIES)
    selected = random.sample(PRODUCTS, random.randint(1, 4))
    items    = []
    subtotal = 0.0
    for pid, name, cat, price in selected:
        qty  = random.randint(1, 3)
        disc = random.choice([0, 0, 0, 0.05, 0.10, 0.15])
        items.append({
            "product_id":   pid,
            "product_name": name,
            "category":     cat,
            "quantity":     qty,
            "unit_price":   price,
            "discount_pct": disc,
        })
        subtotal += price * qty * (1 - disc)

    subtotal = round(subtotal, 2)
    tax      = round(subtotal * 0.08, 2)
    shipping = round(random.uniform(0, 15), 2)
    ts       = now_iso()

    return {
        "order_id":         str(uuid.uuid4()),
        "user_id":          user_id,
        "session_id":       session_id,
        "status":           "PENDING",
        "items":            items,
        "subtotal":         subtotal,
        "tax":              tax,
        "shipping_cost":    shipping,
        "total_amount":     round(subtotal + tax + shipping, 2),
        "currency":         CURRENCY_MAP.get(country, "USD"),
        "shipping_country": country,
        "payment_method":   random.choice(PAYMENT_METHODS),
        "created_at":       ts,
        "updated_at":       ts,
    }


def make_payment(order: dict) -> dict:
    success = random.random() > 0.05  # 95% success
    return {
        "payment_id":     str(uuid.uuid4()),
        "order_id":       order["order_id"],
        "user_id":        order["user_id"],
        "amount":         order["total_amount"],
        "currency":       order["currency"],
        "status":         "COMPLETED" if success else "FAILED",
        "payment_method": order["payment_method"],
        "gateway":        random.choice(GATEWAYS),
        "gateway_txn_id": str(uuid.uuid4()) if success else None,
        "failure_reason": None if success else random.choice(
                          ["insufficient_funds", "card_declined", "expired_card"]),
        "processed_at":   now_iso(),
    }


def make_user_event(user_id: str, session_id: str) -> dict:
    event_type = random.choice(EVENT_TYPES)
    pid, _, _, _ = random.choice(PRODUCTS)
    return {
        "event_id":    str(uuid.uuid4()),
        "user_id":     user_id,
        "session_id":  session_id,
        "event_type":  event_type,
        "page_url":    f"/products/{pid}" if "PRODUCT" in event_type else "/home",
        "product_id":  pid if "PRODUCT" in event_type or "CART" in event_type else None,
        "search_query": "headphones" if event_type == "SEARCH" else None,
        "device_type": random.choice(DEVICES),
        "country":     random.choice(COUNTRIES),
        "timestamp":   now_iso(),
    }


# Producer 

class EcommerceProducer:
    TOPICS = ["orders", "payments", "user-events"]

    def __init__(self, bootstrap_servers: str):
        self.producer = Producer({
            "bootstrap.servers":                    bootstrap_servers,
            "enable.idempotence":                   True,   # Exactly-once
            "acks":                                 "all",
            "retries":                              5,
            "max.in.flight.requests.per.connection": 1,
            "compression.type":                     "snappy",
            "batch.size":                           16384,
            "linger.ms":                            10,
        })
        logger.info(f"Producer connected to {bootstrap_servers}")

    def _on_delivery(self, err, msg):
        topic = msg.topic()
        if err:
            PRODUCE_ERRORS.labels(topic=topic).inc()
            logger.error(f"Delivery failed [{topic}]: {err}")
        else:
            MESSAGES_PRODUCED.labels(topic=topic).inc()

    def send(self, topic: str, key: str, value: dict):
        with PRODUCE_LATENCY.labels(topic=topic).time():
            self.producer.produce(
                topic=topic,
                key=key.encode("utf-8"),
                value=json.dumps(value).encode("utf-8"),
                callback=self._on_delivery,
            )
            self.producer.poll(0)

    def run(self, events_per_second: float = 10.0):
        logger.info(f"Producing at ~{events_per_second} events/sec")
        delay = 1.0 / events_per_second
        sessions: dict = {}

        while True:
            user_id = f"user_{random.randint(1, 500):04d}"
            if user_id not in sessions or random.random() < 0.1:
                sessions[user_id] = str(uuid.uuid4())
            session_id = sessions[user_id]

            # Always emit a user behavioural event
            self.send("user-events", user_id,
                      make_user_event(user_id, session_id))

            # 30% chance of an order + payment
            if random.random() < 0.30:
                order = make_order(user_id, session_id)
                self.send("orders", order["order_id"], order)
                time.sleep(0.05)
                payment = make_payment(order)
                self.send("payments", payment["payment_id"], payment)

            self.producer.flush()
            time.sleep(delay)


if __name__ == "__main__":
    start_http_server(8000)
    p = EcommerceProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    )
    p.run(events_per_second=float(os.getenv("EVENTS_PER_SECOND", "10")))
