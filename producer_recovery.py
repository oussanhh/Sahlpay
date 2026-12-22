#!/usr/bin/env python3
"""Generateur de donnees synthetiques pour SahlPay.ma."""

import argparse
import json
import random
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

CITIES = [
    "Casablanca", "Rabat", "Sale", "Marrakech", "Fes",
    "Tangier", "Agadir", "Meknes", "Oujda", "Kenitra",
]
CATEGORIES = [
    "Alimentation", "Restauration", "Transport", "Commerce",
    "Sante", "Loisirs", "Services",
]
CHANNELS = ["APP", "QR", "USSD"]
STATUSES = ["INITIATED", "AUTHORIZED", "COMPLETED", "REJECTED", "REVERSED"]
STATUS_WEIGHTS = [5, 10, 75, 8, 2]


def build_merchants(rng, count=120):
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
    tx_type = rng.choices(["P2M", "P2P"], weights=[65, 35], k=1)[0]
    merchant = rng.choice(merchants) if tx_type == "P2M" else None

    if merchant:
        city = merchant["city"]
        payee_id = merchant["merchant_id"]
    else:
        city = rng.choice(CITIES)
        payee_id = f"W-{rng.randint(1, 25000):06d}"

    # Quelques appareils partages pour les futurs exercices de detection.
    if index % 97 == 0:
        device_id = "DEV-SHARED-001"
    elif index % 131 == 0:
        device_id = "DEV-SHARED-002"
    else:
        device_id = f"DEV-{rng.randint(1, 18000):06d}"

    # Quelques beneficiaires P2P concentrent anormalement les paiements.
    if tx_type == "P2P" and index % 89 == 0:
        payee_id = "W-COLLECTOR-001"

    amount = round(min(rng.lognormvariate(4.0, 1.0), 15000), 2)
    event_time = base_time - timedelta(seconds=rng.randint(0, 30 * 24 * 3600))

    # Environ 5 % d'evenements tardifs.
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
        "status": rng.choices(STATUSES, weights=STATUS_WEIGHTS, k=1)[0],
        "amount_mad": amount,
        "event_time": event_time.isoformat(timespec="seconds").replace("+00:00", "Z"),
    }


def generate_files(n, output_dir, seed):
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

    # Injecte environ 2 % de doublons exacts sans changer le nombre de lignes.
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


def main():
    parser = argparse.ArgumentParser(
        description="Generateur de donnees synthetiques SahlPay.ma"
    )
    parser.add_argument("--mode", choices=["file"], default="file")
    parser.add_argument("--n", type=int, default=50000)
    parser.add_argument("--output-dir", type=Path, default=Path("data"))
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    generate_files(args.n, args.output_dir, args.seed)


if __name__ == "__main__":
    main()
