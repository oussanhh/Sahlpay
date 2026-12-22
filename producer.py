
#!/usr/bin/env python3
"""Generateur de donnees synthetiques pour SahlPay.ma."""

import argparse
import json
import random
import time
import uuid

from datetime import datetime, timedelta, timezone
from pathlib import Path

from kafka import KafkaProducer


CITIES = [
    "Casablanca", "Rabat", "Sale", "Marrakech", "Fes",
    "Tangier", "Agadir", "Meknes", "Oujda", "Kenitra",
]

CATEGORIES = [
    "Alimentation", "Restauration", "Transport", "Commerce",
    "Sante", "Loisirs", "Services",
]

CHANNELS = ["APP", "QR", "USSD"]

STATUSES = [
    "INITIATED", "AUTHORIZED", "COMPLETED", "REJECTED", "REVERSED"
]

STATUS_WEIGHTS = [5, 10, 75, 8, 2]


def build_merchants(rng, count=120):
    """Construit le referentiel synthetique des commercants."""
    merchants = []

    for i in range(1, count + 1):
        merchants.append({
            "merchant_id": f"M-{i:04d}",
            "merchant_name": f"Commerce SahlPay {i:03d}",
            "category": rng.choice(CATEGORIES),
            "city": rng.choice(CITIES),
        })

    return merchants


def make_transaction(rng, merchants, index, base_time):
    """Genere une transaction historique."""
    tx_type = rng.choices(
        ["P2M", "P2P"], weights=[65, 35], k=1
    )[0]

    merchant = rng.choice(merchants) if tx_type == "P2M" else None

    if merchant:
        city = merchant["city"]
        payee_id = merchant["merchant_id"]
    else:
        city = rng.choice(CITIES)
        payee_id = f"W-{rng.randint(1, 25000):06d}"

    if index % 97 == 0:
        device_id = "DEV-SHARED-001"
    elif index % 131 == 0:
        device_id = "DEV-SHARED-002"
    else:
        device_id = f"DEV-{rng.randint(1, 18000):06d}"

    if tx_type == "P2P" and index % 89 == 0:
        payee_id = "W-COLLECTOR-001"

    amount = round(
        min(rng.lognormvariate(4.0, 1.0), 15000), 2
    )

    event_time = base_time - timedelta(
        seconds=rng.randint(0, 30 * 24 * 3600)
    )

    if rng.random() < 0.05:
        event_time -= timedelta(hours=rng.randint(2, 72))

    return {
        "tx_id": str(uuid.UUID(int=rng.getrandbits(128))),
        "type": tx_type,
        "payer_wallet": f"W-{rng.randint(1, 30000):06d}",
        "payee_id": payee_id,
        "device_id": device_id,
        "city": city,
        "channel": rng.choice(CHANNELS),
        "status": rng.choices(
            STATUSES, weights=STATUS_WEIGHTS, k=1
        )[0],
        "amount_mad": amount,
        "event_time": event_time.isoformat(
            timespec="seconds"
        ).replace("+00:00", "Z"),
    }


def generate_files(n, output_dir, seed):
    """Genere les transactions historiques et le referentiel commercants."""
    if n <= 0:
        raise ValueError("--n doit etre superieur a 0.")

    rng = random.Random(seed)
    output_dir.mkdir(parents=True, exist_ok=True)

    merchants = build_merchants(rng)
    base_time = datetime.now(timezone.utc)

    transactions = [
        make_transaction(rng, merchants, i, base_time)
        for i in range(n)
    ]

    duplicate_count = round(n * 0.02) if n >= 50 else 0

    if duplicate_count:
        sources = rng.sample(range(n), k=duplicate_count)
        targets = rng.sample(range(n), k=duplicate_count)

        for target, source in zip(targets, sources):
            transactions[target] = transactions[source].copy()

    rng.shuffle(transactions)

    transactions_path = output_dir / "transactions_history.jsonl"

    with transactions_path.open("w", encoding="utf-8") as f:
        for transaction in transactions:
            f.write(json.dumps(transaction, ensure_ascii=False) + "\n")

    merchants_path = output_dir / "merchants.json"

    with merchants_path.open("w", encoding="utf-8") as f:
        json.dump(merchants, f, ensure_ascii=False, indent=2)

    print(f"Transactions generees : {n}")
    print(f"Doublons injectes : {duplicate_count}")
    print(f"Fichier transactions : {transactions_path.resolve()}")
    print(f"Fichier commercants : {merchants_path.resolve()}")


def make_stream_transaction(rng, merchants, index, late_rate, late_minutes):
    """Genere une transaction pour le flux Kafka."""
    base_time = datetime.now(timezone.utc)

    transaction = make_transaction(
        rng, merchants, index, base_time
    )

    # Les evenements normaux peuvent arriver avec un leger retard.
    event_time = base_time - timedelta(
        seconds=rng.randint(0, 30)
    )

    # Injection controlee d'evenements tardifs.
    if rng.random() < late_rate:
        event_time -= timedelta(minutes=late_minutes)

    transaction["event_time"] = event_time.isoformat(
        timespec="seconds"
    ).replace("+00:00", "Z")

    return transaction


def produce_to_kafka(
    n,
    seed,
    bootstrap_servers,
    topic,
    interval,
    late_rate,
    late_minutes,
    duplicate_rate,
):
    """Publie des transactions dans Kafka.

    Si n vaut None, la production continue jusqu'a Ctrl+C.
    """
    if interval <= 0:
        raise ValueError("L'intervalle doit etre positif.")

    if not 0 <= late_rate <= 1:
        raise ValueError("--late-rate doit etre entre 0 et 1.")

    if not 0 <= duplicate_rate <= 1:
        raise ValueError("--duplicate-rate doit etre entre 0 et 1.")

    if late_minutes < 0:
        raise ValueError("--late-minutes ne peut pas etre negatif.")

    rng = random.Random(seed)
    merchants = build_merchants(rng)

    producer = KafkaProducer(
    bootstrap_servers=bootstrap_servers,
    api_version=(3, 9, 0),
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(
        value, ensure_ascii=False
    ).encode("utf-8"),
    acks="all",
    retries=5,
)
    

    sent = 0
    duplicated = 0
    late_count = 0

    print(f"Kafka : {bootstrap_servers}")
    print(f"Topic : {topic}")
    print(f"Cadence : {1.0 / interval:.2f} transactions/seconde")
    print("Production continue : Ctrl+C pour arreter" if n is None
          else f"Nombre de transactions : {n}")

    try:
        while n is None or sent < n:
            transaction = make_stream_transaction(
                rng, merchants, sent,
                late_rate, late_minutes
            )

            event_time = datetime.fromisoformat(
                transaction["event_time"].replace("Z", "+00:00")
            )

            if (
                datetime.now(timezone.utc) - event_time
            ).total_seconds() >= late_minutes * 60:
                late_count += 1

            future = producer.send(
                topic,
                key=transaction["tx_id"],
                value=transaction,
            )

            metadata = future.get(timeout=30)

            sent += 1

            print(
                f"[{sent}] ACK partition={metadata.partition} "
                f"offset={metadata.offset} "
                f"tx_id={transaction['tx_id']} "
                f"status={transaction['status']}"
            )

            # Injection facultative de doublons.
            if rng.random() < duplicate_rate:
                duplicate_future = producer.send(
                    topic,
                    key=transaction["tx_id"],
                    value=transaction.copy(),
                )

                duplicate_future.get(timeout=30)
                duplicated += 1

                print(
                    f"[DUPLICATE] tx_id={transaction['tx_id']}"
                )

            time.sleep(interval)

    except KeyboardInterrupt:
        print("\nArret demande par l'utilisateur.")

    finally:
        producer.flush()
        producer.close()

        print("\n=== BILAN PRODUCTEUR ===")
        print(f"Transactions originales : {sent}")
        print(f"Doublons supplementaires : {duplicated}")
        print(f"Evenements tardifs approx. : {late_count}")
        print("Producteur Kafka ferme proprement.")


def main():
    parser = argparse.ArgumentParser(
        description="Generateur de donnees synthetiques SahlPay.ma"
    )

    parser.add_argument(
        "--mode", choices=["file", "kafka"], default="file"
    )
    parser.add_argument("--n", type=int, default=None)
    parser.add_argument(
        "--output-dir", type=Path, default=Path("data")
    )
    parser.add_argument("--seed", type=int, default=42)

    parser.add_argument(
        "--bootstrap-servers", default="localhost:9094"
    )
    parser.add_argument("--topic", default="transactions")

    parser.add_argument(
        "--rate",
        type=float,
        default=None,
        help="Nombre de transactions par seconde."
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=1.0,
        help="Ancien parametre : secondes entre deux transactions."
    )

    parser.add_argument("--late-rate", type=float, default=0.0)
    parser.add_argument("--late-minutes", type=int, default=15)
    parser.add_argument("--duplicate-rate", type=float, default=0.0)

    args = parser.parse_args()

    if args.mode == "file":
        n = args.n if args.n is not None else 50000
        generate_files(n, args.output_dir, args.seed)

    else:
        if args.rate is not None:
            if args.rate <= 0:
                parser.error("--rate doit etre strictement positif.")
            interval = 1.0 / args.rate
        else:
            interval = args.interval

        produce_to_kafka(
            n=args.n,
            seed=args.seed,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
            interval=interval,
            late_rate=args.late_rate,
            late_minutes=args.late_minutes,
            duplicate_rate=args.duplicate_rate,
        )


if __name__ == "__main__":
    main()
