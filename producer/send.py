"""One source record per Kafka message. Never write directly to PostgreSQL."""
import csv
import json
import os
import time
from pathlib import Path

from kafka import KafkaProducer


def records(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        for row in reader:
            if len(row) != 50 or None in row or None in row.values():
                raise ValueError(f"{path}:{reader.line_num} invalid record")
            yield {"source_file": path.name, **row}


if __name__ == "__main__":
    files = sorted(Path("data").glob("MOCK_DATA*.csv"))
    if len(files) != 10:
        raise ValueError(f"Expected 10 CSV files, got {len(files)}")
    delay = float(os.getenv("DELAY_MS", "0")) / 1000
    producer = KafkaProducer(bootstrap_servers="kafka:9092", acks="all", retries=5,
                             api_version_auto_timeout_ms=60000,
                             linger_ms=20, max_in_flight_requests_per_connection=1)
    for path in files:
        pending = []
        for record in records(path):
            key = f"{path.name}:{record['id']}".encode()
            value = json.dumps(record, ensure_ascii=False).encode()
            pending.append(producer.send("sales", key=key, value=value))
            if delay:
                time.sleep(delay)
        for message in pending:
            message.get(timeout=60)
        print(f"{path.name}: {len(pending)} acknowledged")
        if len(pending) != 1000:
            raise ValueError("Expected 1000 records per file")
    producer.close()
