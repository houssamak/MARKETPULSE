"""Check the versioned NiFi graph without a running server."""

from unittest.mock import Mock

from ingestion.nifi_flow import provision


def test_flow_retains_failures_and_publishes_symbol_key() -> None:
    server = Mock()
    seen = []

    def request(method, url, **kwargs):
        component = kwargs.get("json", {}).get("component", {})
        seen.append((method, url, component))
        response = Mock()
        response.json.return_value = (
            {"processGroupFlow": {"id": "root", "flow": {"processGroups": []}}}
            if method == "GET" else {"id": str(len(seen))}
        )
        return response

    server.request.side_effect = request
    provision(server, "https://localhost/nifi-api", "/outbox", "/rejects", "kafka:9092", "bars")
    processor = next(item for _, _, item in seen if item.get("type", "").endswith("PublishKafka_2_6"))
    assert processor["config"]["properties"]["topic"] == "bars"
    assert processor["config"]["properties"]["Failure Strategy"] == "Rollback"
    assert any(item.get("config", {}).get("properties", {}).get("kafka.key") == "$.payload.symbol"
               for _, _, item in seen)
    failures = [item for _, _, item in seen if item.get("selectedRelationships") == ("failure",)]
    assert len(failures) == 2 and all(item["flowFileExpiration"] == "0 sec" for item in failures)
    assert seen[-1][0] == "PUT"
