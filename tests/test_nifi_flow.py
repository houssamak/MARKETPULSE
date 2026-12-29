"""Check the versioned NiFi graph without a running server."""

from unittest.mock import MagicMock, Mock

import pytest

from ingestion.nifi_flow import main, provision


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


@pytest.mark.parametrize("prefix", ["MP_NIFI", "NIFI"])
def test_cli_loads_dotenv_credentials_and_compose_port(prefix, monkeypatch, capsys):
    from unittest.mock import patch

    session = Mock()
    session.headers = {}
    session.post.return_value.text = "fake-token-not-to-log"
    factory = MagicMock()
    factory.return_value.__enter__.return_value = session
    monkeypatch.setattr("ingestion.nifi_flow.requests.Session", factory)
    monkeypatch.setattr("ingestion.nifi_flow.dotenv_values", lambda *args, **kwargs: {
        prefix + "_USERNAME": "fake-user", prefix + "_PASSWORD": "fake-password",
        "MP_NIFI_TEST_SELF_SIGNED": "1",
    })
    deploy = Mock(return_value="group-id")
    monkeypatch.setattr("ingestion.nifi_flow.provision", deploy)
    with patch.dict("ingestion.nifi_flow.os.environ", {}, clear=True):
        main()
    assert session.post.call_args.args[0] == "https://localhost:18444/nifi-api/access/token"
    assert session.post.call_args.kwargs["data"] == {"username": "fake-user", "password": "fake-password"}
    assert session.verify is False
    captured = capsys.readouterr()
    assert "fake-password" not in captured.out + captured.err
    assert "fake-token-not-to-log" not in captured.out + captured.err


def test_self_signed_exception_is_rejected_for_remote_hosts(monkeypatch):
    from unittest.mock import patch

    monkeypatch.setattr("ingestion.nifi_flow.dotenv_values", lambda *args, **kwargs: {
        "MP_NIFI_API": "https://example.invalid/nifi-api", "MP_NIFI_TEST_SELF_SIGNED": "1",
    })
    with patch.dict("ingestion.nifi_flow.os.environ", {}, clear=True):
        with pytest.raises(ValueError, match="loopback"):
            main()


def test_existing_complete_group_is_resumed_without_duplicate_processors():
    server = Mock()
    processors = [{"component": {"type": "nifi." + kind, "config": {
        "schedulingPeriod": "1 sec" if kind == "GetFile" else "0 sec", "properties": {
        "bootstrap.servers": "kafka:9092", "topic": "bars",
    }}}} for kind in ["GetFile", "EvaluateJsonPath", "RouteOnAttribute", "PublishKafka_2_6", "PutFile"]]
    responses = [
        {"processGroupFlow": {"id": "root", "flow": {"processGroups": [
            {"id": "existing", "component": {"name": "MarketPulse outbox to Kafka"}}
        ]}}},
        {"processGroupFlow": {"flow": {"processors": processors, "connections": [{}] * 7}}},
        {},
    ]
    server.request.side_effect = [Mock(json=Mock(return_value=value)) for value in responses]
    assert provision(server, "https://localhost/nifi-api", "/outbox", "/rejects", "kafka:9092", "bars") == "existing"
    assert [call.args[0] for call in server.request.call_args_list] == ["GET", "GET", "PUT"]
