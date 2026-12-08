import csv
from pathlib import Path

OUT = Path("data/raw")
OUT.mkdir(parents=True, exist_ok=True)
# Seed is authoritative: drop any leftover CSVs (e.g. from airflow-e2e extras).
for stale in OUT.glob("*.csv"):
    stale.unlink()
header = [
    "transaction_id",
    "customer_id",
    "transaction_amount",
    "currency",
    "transaction_timestamp",
    "transaction_status",
    "ingestion_timestamp",
]

datasets = {
    "transactions_2026-11-28.csv": [
        [
            "TXN001",
            "C001",
            "125.50",
            "zar",
            "2026-11-28T08:10:00Z",
            "settled",
            "2026-11-28T08:11:00Z",
        ],
        [
            "TXN002",
            "C002",
            "89.99",
            "zar",
            "2026-11-28T09:20:00Z",
            "settled",
            "2026-11-28T09:21:00Z",
        ],
        [
            "TXN003",
            "C003",
            "450.00",
            "zar",
            "2026-11-27T14:00:00Z",
            "settled",
            "2026-11-28T10:00:00Z",
        ],
        ["TXN004", "C004", "ABC", "zar", "2026-11-28T10:00:00Z", "settled", "2026-11-28T10:01:00Z"],
        ["TXN005", "", "10.00", "zar", "2026-11-28T11:00:00Z", "settled", "2026-11-28T11:01:00Z"],
        ["TXN006", "C006", "75.25", "zar", "not-a-timestamp", "settled", "2026-11-28T12:00:00Z"],
        [
            "TXN007",
            "C007",
            "20.00",
            "zar",
            "2026-11-28T13:00:00Z",
            "settled",
            "2026-11-28T13:01:00Z",
        ],
    ],
    "transactions_2026-11-29.csv": [
        [
            "TXN002",
            "C002",
            "99.99",
            "zar",
            "2026-11-28T09:20:00Z",
            "settled",
            "2026-11-29T08:00:00Z",
        ],
        [
            "TXN008",
            "C008",
            "1000.00",
            "zar",
            "2026-11-29T08:30:00Z",
            "settled",
            "2026-11-29T08:31:00Z",
        ],
        [
            "TXN009",
            "C009",
            "-5.00",
            "zar",
            "2026-11-29T09:00:00Z",
            "settled",
            "2026-11-29T09:01:00Z",
        ],
        [
            "TXN010",
            "C010",
            "34.50",
            "zar",
            "2026-11-29T10:00:00Z",
            "settled",
            "2026-11-29T10:01:00Z",
        ],
        [
            "TXN011",
            "C011",
            "55.00",
            "ZAR",
            "2026-11-25T10:00:00Z",
            "settled",
            "2026-11-29T11:00:00Z",
        ],
    ],
    "transactions_2026-11-30.csv": [
        [
            "TXN012",
            "C012",
            "600.00",
            "zar",
            "2026-11-30T08:00:00Z",
            "settled",
            "2026-11-30T08:01:00Z",
        ],
        [
            "TXN013",
            "C013",
            "80.00",
            "zar",
            "2026-11-30T09:00:00Z",
            "settled",
            "2026-11-30T09:01:00Z",
        ],
        [
            "TXN013",
            "C013",
            "80.00",
            "zar",
            "2026-11-30T09:00:00Z",
            "settled",
            "2026-11-30T09:02:00Z",
        ],
        ["", "C014", "20.00", "zar", "2026-11-30T10:00:00Z", "settled", "2026-11-30T10:01:00Z"],
        [
            "TXN014",
            "C014",
            "25.00",
            "USD",
            "2026-11-30T11:00:00Z",
            "settled",
            "2026-11-30T11:01:00Z",
        ],
    ],
}
for filename, rows in datasets.items():
    with (OUT / filename).open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        writer.writerows(rows)
print(f"Wrote {sum(map(len, datasets.values()))} sample rows to {OUT}")
