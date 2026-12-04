"""Ciągły symulator strumienia zamówień e-commerce dla Lab 9 (Apache Kafka).

Może działać:
1. Jako kontener Docker Compose (`order-producer`), sterowany zmiennymi środowiskowymi.
2. Ręcznie z terminala (np. w JupyterLab), z własnymi parametrami:
       python stream_producer.py --rate 5 --anomaly-rate 0.15 --late-rate 0.15

Generuje zdarzenia JSON spójne z domeną Mini-E-Commerce z Lab 7 i Lab 8,
wstrzykując celowo niewielki odsetek anomalii (do wykrywania alertów)
oraz zdarzeń opóźnionych (do testów watermarkingu w Spark Structured Streaming).
"""

from __future__ import annotations

import argparse
import json
import os
import random
import signal
import sys
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError, TopicAlreadyExistsError

CATEGORIES: dict[str, tuple[float, float]] = {
    "Elektronika": (120.0, 3500.0),
    "Książki": (25.0, 140.0),
    "Dom i Ogród": (40.0, 850.0),
    "Sport": (50.0, 1200.0),
    "Moda": (35.0, 600.0),
    "Gaming": (80.0, 2800.0),
}

CITIES: list[str] = [
    "Warszawa",
    "Kraków",
    "Gdańsk",
    "Wrocław",
    "Poznań",
    "Olsztyn",
    "Berlin",
    "Prague",
]

PAYMENT_METHODS: list[str] = ["BLIK", "CARD", "TRANSFER", "COD"]

_running = True


def _handle_stop(signum: int, _frame) -> None:
    global _running
    print(f"\n[STOP] Otrzymano sygnał {signum} — zamykam symulator strumienia...", flush=True)
    _running = False


def ensure_topic(bootstrap_servers: str, topic: str, num_partitions: int) -> None:
    """Tworzy temat Kafki o zadanej liczbie partycji, jeśli jeszcze nie istnieje."""
    for attempt in range(1, 21):
        try:
            admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers)
            try:
                admin.create_topics(
                    [NewTopic(name=topic, num_partitions=num_partitions, replication_factor=1)]
                )
                print(
                    f"[INIT] Utworzono temat '{topic}' ({num_partitions} partycje).",
                    flush=True,
                )
            except TopicAlreadyExistsError:
                print(f"[INIT] Temat '{topic}' już istnieje.", flush=True)
            finally:
                admin.close()
            return
        except KafkaError as exc:
            print(
                f"[WAIT] Próba {attempt}/20 — oczekiwanie na brokera Kafka ({bootstrap_servers}): {exc}",
                flush=True,
            )
            time.sleep(2)
    raise RuntimeError(f"Nie udało się połączyć z brokerem Kafka: {bootstrap_servers}")


def build_event(
    seq: int,
    rng: random.Random,
    anomaly_rate: float,
    late_rate: float,
) -> tuple[dict, str]:
    """Tworzy pojedyncze zdarzenie zamówienia wraz z etykietą diagnostyczną."""
    now = datetime.now(timezone.utc)
    is_late = rng.random() < late_rate
    if is_late:
        delay_sec = rng.randint(15, 75)
        event_dt = now - timedelta(seconds=delay_sec)
    else:
        event_dt = now

    category = rng.choice(list(CATEGORIES.keys()))
    low, high = CATEGORIES[category]
    unit_price = round(rng.uniform(low, high), 2)
    quantity = rng.choices([1, 2, 3, 4], weights=[60, 25, 10, 5])[0]
    total_amount = round(unit_price * quantity, 2)
    status = rng.choices(["PAID", "PENDING", "CANCELLED"], weights=[82, 12, 6])[0]

    tag = ""
    if rng.random() < anomaly_rate:
        if rng.random() < 0.5:
            # Anomalia typu 1: podejrzanie wysoka kwota transakcji
            total_amount = round(rng.uniform(12000.0, 35000.0), 2)
            status = "PAID"
            tag = " [ANOMALY:HIGH_AMOUNT]"
        else:
            # Anomalia typu 2: uszkodzony rekord (ilość <= 0 / ujemna kwota)
            quantity = 0
            total_amount = round(-rng.uniform(10.0, 250.0), 2)
            status = "FAILED"
            tag = " [ANOMALY:INVALID_AMOUNT]"

    if is_late:
        tag += " [LATE]"

    customer_id = rng.randint(1, 500)
    event = {
        "event_id": f"evt_{int(now.timestamp())}_{seq:06d}",
        "order_id": 500_000 + seq,
        "customer_id": customer_id,
        "category": category,
        "city": rng.choice(CITIES),
        "payment_method": rng.choice(PAYMENT_METHODS),
        "quantity": quantity,
        "unit_price": unit_price,
        "total_amount": total_amount,
        "status": status,
        "event_time": event_dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "is_late_simulated": is_late,
    }
    return event, tag


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Symulator strumienia zamówień e-commerce dla Apache Kafka")
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        help="Adres brokera Kafka (domyślnie env KAFKA_BOOTSTRAP_SERVERS lub kafka:9092)",
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TOPIC", "orders_stream"),
        help="Nazwa docelowego tematu Kafki (domyślnie orders_stream)",
    )
    parser.add_argument(
        "--partitions",
        type=int,
        default=int(os.getenv("PARTITIONS", "3")),
        help="Liczba partycji przy tworzeniu tematu (domyślnie 3)",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=float(os.getenv("STREAM_RATE", "2.0")),
        help="Średnia liczba zdarzeń na sekundę (domyślnie 2.0)",
    )
    parser.add_argument(
        "--anomaly-rate",
        type=float,
        default=float(os.getenv("ANOMALY_RATE", "0.08")),
        help="Udział wstrzykiwanych anomalii 0..1 (domyślnie 0.08)",
    )
    parser.add_argument(
        "--late-rate",
        type=float,
        default=float(os.getenv("LATE_RATE", "0.10")),
        help="Udział zdarzeń spóźnionych 0..1 (domyślnie 0.10)",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=0,
        help="Maksymalna liczba zdarzeń (0 = nieskończony strumień)",
    )
    return parser.parse_args()


def main() -> None:
    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)

    args = parse_args()
    ensure_topic(args.bootstrap_servers, args.topic, args.partitions)

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        key_serializer=lambda k: str(k).encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
    )

    rng = random.Random()
    sleep_sec = 1.0 / max(args.rate, 0.1)
    seq = 0

    print(
        f"[START] Symulator strumienia uruchomiony -> {args.bootstrap_servers} / topic='{args.topic}' "
        f"(rate={args.rate}/s, anomaly={args.anomaly_rate:.0%}, late={args.late_rate:.0%})",
        flush=True,
    )

    try:
        while _running:
            seq += 1
            event, tag = build_event(seq, rng, args.anomaly_rate, args.late_rate)
            producer.send(args.topic, key=event["customer_id"], value=event)

            if seq <= 5 or seq % 10 == 0 or tag:
                print(
                    f"[{datetime.now().strftime('%H:%M:%S')}] Sent #{seq:05d} | "
                    f"key=cust_{event['customer_id']:03d} | {event['city']:<8} | "
                    f"{event['category']:<11} | {event['total_amount']:>8.2f} PLN | {event['status']}{tag}",
                    flush=True,
                )

            if args.max_events > 0 and seq >= args.max_events:
                print(f"[DONE] Osiągnięto limit {args.max_events} zdarzeń.", flush=True)
                break

            time.sleep(sleep_sec)
    finally:
        producer.flush(timeout=5)
        producer.close(timeout=5)
        print(f"[EXIT] Zakończono po wysłaniu {seq} zdarzeń.", flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"[ERROR] {exc}", file=sys.stderr, flush=True)
        sys.exit(1)
