"""Provision the versioned MarketPulse NiFi flow through the NiFi API."""

import os
import time
from urllib.parse import urlsplit

import requests
from dotenv import dotenv_values

from config.paths import PROJECT_ROOT


def provision(session: requests.Session, base: str, inbox: str, rejects: str,
              brokers: str, topic: str) -> str:
    """Create or safely resume a durable outbox-to-Kafka process group."""
    def call(method: str, path: str, **kwargs) -> dict:
        response = session.request(method, base + path, timeout=30, **kwargs)
        response.raise_for_status()
        return response.json()

    root = call("GET", "/flow/process-groups/root")["processGroupFlow"]
    name = "MarketPulse outbox to Kafka"
    existing = [child for child in root["flow"]["processGroups"] if child["component"]["name"] == name]
    if existing:
        if len(existing) != 1:
            raise RuntimeError("Plusieurs groupes MarketPulse : intervention requise")
        group = existing[0]["id"]
        flow = call("GET", f"/flow/process-groups/{group}")["processGroupFlow"]["flow"]
        processors = flow.get("processors", [])
        expected = {"GetFile", "EvaluateJsonPath", "RouteOnAttribute", "PublishKafka_2_6", "PutFile"}
        kinds = {item["component"]["type"].rsplit(".", 1)[-1] for item in processors}
        if kinds != expected or len(processors) != 5 or len(flow.get("connections", [])) != 7:
            raise RuntimeError("Groupe MarketPulse incomplet : conserver les files et inspecter le flux")
        publisher = next(item["component"] for item in processors
                         if item["component"]["type"].endswith(".PublishKafka_2_6"))
        properties = publisher["config"]["properties"]
        if properties.get("bootstrap.servers") != brokers or properties.get("topic") != topic:
            raise RuntimeError("Le flux existant cible un autre broker ou topic ; aucune modification appliquée")
        # A one-second delay on every processor limits the graph to one event/sec.
        changes = [(item, "1 sec" if item["component"]["type"].endswith(".GetFile") else "0 sec")
                   for item in processors]
        changes = [(item, period) for item, period in changes
                   if item["component"]["config"].get("schedulingPeriod") != period]
        if changes:
            call("PUT", f"/flow/process-groups/{group}", json={"id": group, "state": "STOPPED"})
            for item, period in changes:
                processor_id = item["id"]
                deadline = time.monotonic() + 30
                while True:
                    current = call("GET", f"/processors/{processor_id}")
                    active = current.get("status", {}).get("aggregateSnapshot", {}).get("activeThreadCount", 0)
                    if current["component"]["state"] == "STOPPED" and active == 0:
                        break
                    if time.monotonic() >= deadline:
                        raise RuntimeError("Arrêt du processeur NiFi non confirmé ; files conservées")
                    time.sleep(0.25)
                call("PUT", f"/processors/{processor_id}", json={
                    "revision": current["revision"], "component": {
                        "id": processor_id, "config": {"schedulingPeriod": period},
                    },
                })
        call("PUT", f"/flow/process-groups/{group}", json={"id": group, "state": "RUNNING"})
        return group
    group = call("POST", f"/process-groups/{root['id']}/process-groups", json={
        "revision": {"version": 0}, "component": {"name": name, "position": {"x": 0, "y": 0}}
    })["id"]

    def processor(name: str, kind: str, properties: dict, x: int,
                  terminate: list[str] | None = None) -> str:
        return call("POST", f"/process-groups/{group}/processors", json={
            "revision": {"version": 0}, "component": {
                "name": name, "type": kind, "position": {"x": x, "y": 0},
                "config": {"properties": properties,
                           "schedulingPeriod": "1 sec" if kind.endswith(".GetFile") else "0 sec",
                           "autoTerminatedRelationships": terminate or []},
            },
        })["id"]

    files = processor("Lire la boîte d’envoi", "org.apache.nifi.processors.standard.GetFile", {
        "Input Directory": inbox, "File Filter": r".*\.json", "Recurse Subdirectories": "false",
        "Keep Source File": "false",
    }, 0)
    key = processor("Extraire le symbole", "org.apache.nifi.processors.standard.EvaluateJsonPath", {
        "Destination": "flowfile-attribute", "Return Type": "scalar",
        "Path Not Found Behavior": "skip", "kafka.key": "$.payload.symbol",
    }, 430)
    route = processor("Valider la clé Kafka", "org.apache.nifi.processors.standard.RouteOnAttribute", {
        "symbol_valid": "${kafka.key:matches('^[A-Z][A-Z0-9.\\-]*$')}",
    }, 700)
    kafka = processor("Publier vers Kafka", "org.apache.nifi.processors.kafka.pubsub.PublishKafka_2_6", {
        "bootstrap.servers": brokers, "topic": topic, "acks": "all",
        "use-transactions": "false", "Failure Strategy": "Rollback",
        "enable.idempotence": "true",
    }, 860, ["success"])
    rejected = processor("Conserver les rejets", "org.apache.nifi.processors.standard.PutFile", {
        "Directory": rejects, "Conflict Resolution Strategy": "replace",
    }, 1290, ["success"])

    def connect(source: str, target: str, *relationships: str) -> None:
        call("POST", f"/process-groups/{group}/connections", json={
            "revision": {"version": 0}, "component": {
                "source": {"id": source, "groupId": group, "type": "PROCESSOR"},
                "destination": {"id": target, "groupId": group, "type": "PROCESSOR"},
                "selectedRelationships": relationships, "backPressureObjectThreshold": 2000,
                "backPressureDataSizeThreshold": "50 MB", "flowFileExpiration": "0 sec",
            },
        })

    connect(files, key, "success")
    connect(key, route, "matched")
    connect(key, rejected, "unmatched", "failure")
    connect(route, kafka, "symbol_valid")
    connect(route, rejected, "unmatched")
    connect(kafka, kafka, "failure")
    connect(rejected, rejected, "failure")
    call("PUT", f"/flow/process-groups/{group}", json={"id": group, "state": "RUNNING"})
    return group


def main() -> None:
    # Match Compose credentials without requiring PowerShell environment exports.
    env = {**dotenv_values(PROJECT_ROOT / ".env", interpolate=False), **os.environ}
    base = env.get("MP_NIFI_API") or "https://localhost:18444/nifi-api"
    if urlsplit(base).scheme != "https":
        raise ValueError("L’API NiFi doit être accessible en HTTPS")
    with requests.Session() as session:
        session.verify = env.get("MP_NIFI_CA") or True
        if env.get("MP_NIFI_TEST_SELF_SIGNED") == "1":
            if urlsplit(base).hostname not in {"localhost", "127.0.0.1"}:
                raise ValueError("Le certificat de test est réservé au loopback")
            session.verify = False
            import urllib3
            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
        username = env.get("MP_NIFI_USERNAME") or env.get("NIFI_USERNAME")
        password = env.get("MP_NIFI_PASSWORD") or env.get("NIFI_PASSWORD")
        if not username or not password:
            raise ValueError("Configurer MP_NIFI_USERNAME/MP_NIFI_PASSWORD ou NIFI_USERNAME/NIFI_PASSWORD")
        access = session.post(base + "/access/token", data={
            "username": username, "password": password,
        }, timeout=20)
        access.raise_for_status()
        session.headers["Authorization"] = f"Bearer {access.text}"
        print(provision(session, base, env.get("MP_NIFI_INPUT") or "/marketpulse/outbox",
                        env.get("MP_NIFI_REJECT_DIR") or "/marketpulse/rejects",
                        env.get("MP_NIFI_KAFKA_BROKERS") or "kafka:9092",
                        env.get("MP_KAFKA_TOPIC") or "marketpulse.bars.v1"))


if __name__ == "__main__":
    main()
