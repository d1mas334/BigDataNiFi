"""Create the Metabase account, read-only data source and six dashboards."""
import os
import time

import pg8000
import requests
from urllib3 import Retry

from .charts import DASHBOARDS

URL = "http://metabase:3000/api/"
session = requests.Session()
session.mount("http://", requests.adapters.HTTPAdapter(max_retries=Retry(
    total=5, connect=5, read=0, backoff_factor=1)))
EMAIL = "admin@lab.test"
PASSWORD = os.environ["MB_PASSWORD"]


def api(method, path, body=None):
    response = session.request(method, URL + path, json=body, timeout=90)
    if not response.ok:
        raise RuntimeError(f"{path}: {response.status_code} {response.text[:600]}")
    return response.json() if response.content else None


def login():
    for _ in range(150):
        try:
            if session.get(URL + "health", timeout=5).ok:
                break
        except (requests.ConnectionError, requests.Timeout):
            pass
        time.sleep(3)
    else:
        raise TimeoutError("Metabase startup")
    properties = api("GET", "session/properties")
    if not properties["has-user-setup"]:
        result = api("POST", "setup", {
            "token": properties["setup-token"],
            "user": {"first_name": "Big", "last_name": "Data", "email": EMAIL,
                     "password": PASSWORD, "site_name": "Лабораторная №5"},
            "prefs": {"site_name": "Лабораторная №5", "allow_tracking": False},
        })
    else:
        result = api("POST", "session", {"username": EMAIL, "password": PASSWORD})
    session.headers["X-Metabase-Session"] = result["id"]


def database():
    name = "Продажи · PostgreSQL"
    for db in api("GET", "database")["data"]:
        if db["name"] == name:
            return db["id"]
    details = dict(host="postgres", port=5432, dbname="sales", user="viewer",
                   password="LabViewer2026", ssl=False)
    return api("POST", "database", {"name": name, "engine": "postgres",
                                    "details": details})["id"]


def wait_for_data():
    db = pg8000.connect(host="postgres", database="sales", user="viewer", password="LabViewer2026")
    db.autocommit = True
    cursor = db.cursor()
    for _ in range(150):
        cursor.execute("SELECT count(*) FROM report.sales")
        count = cursor.fetchone()[0]
        if count == 10000:
            db.close()
            return
        print(f"Waiting for NiFi: {count}/10000")
        time.sleep(3)
    raise TimeoutError("Check NiFi queues and bulletins")


def configure():
    login()
    wait_for_data()
    db_id = database()
    collection = "ЛР 5 · Продажи"
    folder = next((c for c in api("GET", "collection") if c["name"] == collection), None)
    if not folder:
        folder = api("POST", "collection", {"name": collection, "color": "#509EE3"})
    folder_id = folder["id"]
    items = api("GET", f"collection/{folder_id}/items")["data"]
    existing = {(i["model"], i["name"]): i["id"] for i in items}
    for name, rows in DASHBOARDS.items():
        dash = existing.get(("dashboard", name))
        if not dash:
            dash = api("POST", "dashboard", {"name": name, "collection_id": folder_id})["id"]
        layout = []
        previous = api("GET", f"dashboard/{dash}")["dashcards"]
        positions = {c["card_id"]: c["id"] for c in previous}
        for y, row in enumerate(rows):
            width = 24 // len(row)
            for x, (title, display, sql) in enumerate(row):
                query = {"type": "native", "database": db_id, "native": {"query": sql}}
                settings = {}
                if display in ("line", "bar", "row", "pie"):
                    cols = [part.split('"')[0] for part in sql.split('AS "')[1:]]
                    if display == "pie":
                        settings = {"pie.dimension": cols[0], "pie.metric": cols[1]}
                    else:
                        settings = {"graph.dimensions": cols[:1], "graph.metrics": cols[1:2],
                                    "graph.colors": ["#147D83" if x == 0 else "#5368B5"]}
                body = dict(name=title, dataset_query=query, display=display,
                            visualization_settings=settings, collection_id=folder_id)
                card = existing.get(("card", title))
                if card:
                    api("PUT", f"card/{card}", body)
                else:
                    card = api("POST", "card", body)["id"]
                layout.append(dict(id=positions.get(card, -card), card_id=card,
                                   row=y * 8, col=x * width, size_x=width, size_y=8,
                                   visualization_settings={}, parameter_mappings=[], series=[]))
        api("PUT", f"dashboard/{dash}", {"dashcards": layout})
        print(f"{name} → http://localhost:3000/dashboard/{dash}")


if __name__ == "__main__":
    configure()
