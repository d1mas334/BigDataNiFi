"""Apply the lab flow through the NiFi 2 REST API on a dedicated instance."""
import json
import os
from pathlib import Path
import shutil
import time

import requests
import urllib3

FLOW = json.loads(Path(__file__).with_name("flow.json").read_text())
BASE = "https://nifi:8443/nifi-api/"
session = requests.Session()
session.mount("https://", requests.adapters.HTTPAdapter(max_retries=urllib3.Retry(
    total=5, connect=5, read=0, backoff_factor=1)))
# The lab runs with NiFi's generated, self-signed certificate on a Compose network.
session.verify = False
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


def login():
    for _ in range(150):
        try:
            r = session.post(BASE + "access/token", timeout=10,
                             data={"username": "admin", "password": os.environ["NIFI_PASSWORD"]})
            if r.ok:
                session.headers["Authorization"] = "Bearer " + r.text.strip()
                return
            if r.status_code not in (404, 502, 503):
                raise RuntimeError(f"NiFi login: {r.status_code} {r.text[:300]}")
        except (requests.ConnectionError, requests.Timeout):
            pass
        time.sleep(3)
    raise TimeoutError("NiFi startup")


def api(path, method="GET", body=None):
    r = session.request(method, BASE + path, json=body, timeout=60)
    if not r.ok:
        raise RuntimeError(f"{path}: {r.status_code} {r.text[:800]}")
    return r.json()


def properties(descriptors, spec, ids):
    result = {}
    for key, value in spec["properties"].items():
        matches = [d for d in descriptors.values() if key.lower() in
                   (d["name"].lower(), d["displayName"].lower())]
        if len(matches) != 1:
            raise ValueError(f"{key} not found: {[d['displayName'] for d in descriptors.values()]}")
        desc = matches[0]
        if value.startswith("@"):
            value = ids[value[1:]]
        elif value == "$SCHEMA":
            value = json.dumps({"type": "record", "name": "Sale",
                                "fields": [{"name": f, "type": "string"} for f in FLOW["fields"]]})
        elif value == "$POSTGRES_PASSWORD":
            value = os.environ["POSTGRES_PASSWORD"]
        for option in desc.get("allowableValues") or []:
            item = option["allowableValue"]
            if value.lower() in (item["displayName"].lower(), item["value"].lower()):
                value = item["value"]
                break
        result[desc["name"]] = value
    return result


def start(path, target):
    for _ in range(45):
        item = api(path)
        component = item["component"]
        if component["state"] == target:
            return
        if component.get("validationStatus") != "VALIDATING" and component["state"] in ("DISABLED", "STOPPED"):
            if component.get("validationErrors"):
                raise ValueError(f"{component['name']}: {component['validationErrors']}")
            api(path + "/run-status", "PUT", dict(revision=item["revision"], state=target,
                                                  disconnectedNodeAcknowledged=False))
        time.sleep(1)
    raise TimeoutError(path)


def configure():
    target = Path("/jdbc/postgresql.jar")
    if not target.exists():
        shutil.copyfile("/opt/postgresql.jar", target)
        target.chmod(0o644)
    login()
    root = api("flow/process-groups/root")["processGroupFlow"]["id"]
    group = f"process-groups/{root}/"
    ids = {}
    for is_service in (True, False):
        kind = "controller-services" if is_service else "processors"
        key = "controllerServices" if is_service else "processors"
        types = api("flow/" + ("controller-service-types" if is_service else "processor-types"))[key[:-1] + "Types"]
        items = api("flow/" + group + kind if is_service else group + kind)[key]
        for spec in FLOW["services" if is_service else "processors"]:
            short = spec["type"]
            entry = next(t for t in types if t["type"].endswith("." + short)
                         and t["bundle"]["artifact"] != "nifi-kafka-service-aws-nar")
            full = entry["type"]
            item = next((i for i in items if i["component"]["name"] == spec["name"]
                         and i["component"]["type"] == full), None)
            if not item:
                component = dict(name=spec["name"], type=full, bundle=entry["bundle"])
                if not is_service:
                    component["position"] = spec["position"]
                item = api(group + kind, "POST", {"revision": {"version": 0}, "component": component})
            uid = ids[short] = item["id"]
            path = kind + "/" + uid
            item = api(path)
            component = item["component"]
            if component["state"] in ("DISABLED", "STOPPED"):
                desc = component if is_service else component["config"]
                config = {"properties": properties(desc["descriptors"], spec, ids)}
                if not is_service:
                    config["autoTerminatedRelationships"] = spec.get("terminate", [])
                    config = {"config": config}
                api(path, "PUT", {"revision": item["revision"], "component": {"id": uid, **config}})
            if is_service:
                start(path, "ENABLED")
            print(f"{short}: {uid}")

    connections = api(group + "connections")["connections"]
    for spec in FLOW["connections"]:
        def endpoint(key):
            return {"id": ids[spec[key]], "groupId": root, "type": "PROCESSOR"}
        src, dst = endpoint("from"), endpoint("to")
        if any(c["component"]["source"]["id"] == src["id"] and
               c["component"]["destination"]["id"] == dst["id"] for c in connections):
            continue
        component = dict(source=src, destination=dst, selectedRelationships=spec["relationships"],
                         bends=spec.get("bends", []))
        api(group + "connections", "POST", {"revision": {"version": 0}, "component": component})
    for spec in reversed(FLOW["processors"]):
        start("processors/" + ids[spec["type"]], "RUNNING")
    print("NiFi flow is running")


if __name__ == "__main__":
    configure()
