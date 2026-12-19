"""End-to-end audit. Run from /lab inside the tools container."""
import csv
import json
import os
import sys
import time
from decimal import Decimal
from pathlib import Path

import pg8000
from kafka import KafkaConsumer, TopicPartition

sys.path.insert(0, "/lab")
from metabase import setup as mb
from nifi import setup as nf


def expected_rows():
    rows = {}
    for path in Path("data").glob("MOCK_DATA*.csv"):
        with path.open(encoding="utf-8-sig", newline="") as file:
            data = list(csv.DictReader(file))
        assert len(data) == 1000, path
        for row in data:
            rows[(path.name, row["id"])] = {"source_file": path.name, **row}
    assert len(rows) == 10000
    return rows


def check_kafka(expected):
    consumer = KafkaConsumer(bootstrap_servers="kafka:9092", group_id="nifi-sales",
                             api_version_auto_timeout_ms=60000,
                             enable_auto_commit=False, consumer_timeout_ms=60000)
    partition = TopicPartition("sales", 0)
    # Manual assignment avoids joining or rebalancing NiFi's consumer group.
    consumer.assign([partition])
    end = consumer.end_offsets([partition])[partition]
    assert end >= len(expected), end
    consumer.seek(partition, end - len(expected))
    seen = set()
    for msg in consumer:
        row = json.loads(msg.value)
        key = (row["source_file"], row["id"])
        assert msg.key.decode() == ":".join(key) and expected[key] == row, key
        seen.add(key)
        if msg.offset == end - 1:
            break
    assert seen == expected.keys(), len(seen)
    for _ in range(90):
        offset = consumer.committed(partition)
        if offset == end:
            break
        time.sleep(2)
    consumer.close()
    assert offset == end, (offset, end)
    print(f"Kafka: 10000 messages verified, committed {offset}, lag 0")


def check_database(expected):
    db = pg8000.connect(host="postgres", database="sales", user="lab",
                        password=os.environ["POSTGRES_PASSWORD"])
    db.autocommit = True
    cur = db.cursor()
    for _ in range(120):
        cur.execute("SELECT count(*) FROM sales_raw")
        if cur.fetchone()[0] == 10000:
            break
        time.sleep(2)
    cur.execute("SELECT * FROM sales_raw")
    fields = [c[0] for c in cur.description]
    actual = {(r[0], r[1]): dict(zip(fields, r)) for r in cur.fetchall()}
    assert actual.keys() == expected.keys(), len(actual)
    for key, row in expected.items():
        assert actual[key] == row, (key, [k for k in row if actual[key][k] != row[k]])
    print("PostgreSQL: 10000 rows, all 50 source fields match")
    cur.execute("SELECT records,files,unique_keys,units,revenue,invalid_values,amount_mismatches FROM report.quality")
    result = tuple(cur.fetchone())
    assert result == (10000, 10, 10000, 54623, Decimal("2529852.12"), 0, 10000), result
    for view in ("products", "categories", "clients", "months", "years", "stores",
                 "store_locations", "suppliers", "supplier_countries"):
        cur.execute(f"SELECT sum(revenue) FROM report.{view}")
        assert cur.fetchone()[0] == result[4], view
    for view, count in (("top_products", 10), ("top_clients", 10), ("top_stores", 5),
                        ("top_suppliers", 5), ("months", 12), ("years", 1),
                        ("best", 10), ("worst", 10), ("most_reviewed", 10)):
        cur.execute(f"SELECT count(*) FROM report.{view}")
        assert cur.fetchone()[0] == count, view
    for rows in mb.DASHBOARDS.values():
        for row in rows:
            for title, _, sql in row:
                cur.execute(sql)
                assert cur.fetchone() is not None, title
    db.close()
    print("SQL: totals, rankings, dates and 20 chart queries OK")


def check_flow():
    nf.login()
    for _ in range(45):
        flow = nf.api("flow/process-groups/root")["processGroupFlow"]["flow"]
        processors = flow["processors"]
        queued = sum(c["status"]["aggregateSnapshot"]["flowFilesQueued"] for c in flow["connections"])
        if len(processors) == 2 and all(p["component"]["state"] == "RUNNING" for p in processors) and not queued:
            print("NiFi: 2 running processors, queues empty")
            return
        time.sleep(2)
    raise RuntimeError(f"Check NiFi processors, queued: {queued}")


def check_metabase():
    mb.login()
    folder = next(c for c in mb.api("GET", "collection") if c["name"] == "ЛР 5 · Продажи")
    items = mb.api("GET", f"collection/{folder['id']}/items")["data"]
    dashboards = [i for i in items if i["model"] == "dashboard"]
    assert len(dashboards) == 6
    for dashboard in dashboards:
        dash = mb.api("GET", f"dashboard/{dashboard['id']}")
        titles = {title for row in mb.DASHBOARDS[dash["name"]] for title, _, _ in row}
        assert len(dash["dashcards"]) == len(titles)
        for card in dash["dashcards"]:
            titles.remove(card["card"]["name"])
            result = mb.api("POST", f"card/{card['card_id']}/query", {"parameters": []})
            assert result["status"] == "completed" and result["row_count"] > 0, card["card_id"]
            if card["card"]["name"] == "Средний чек каждого клиента":
                assert result["row_count"] == 10000, result["row_count"]
        print(dash["name"], "OK")


if __name__ == "__main__":
    expected = expected_rows()
    check_kafka(expected)
    check_flow()
    check_database(expected)
    check_metabase()
    print("PASS")
