#!/usr/bin/env python3
"""Verify per-replica metrics, business outcomes, and the provisioned dashboard."""

import base64
import datetime
import json
import math
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

import smoke_test

PROMETHEUS = os.environ.get("PROMETHEUS_URL", "http://localhost:9090").rstrip("/")
GRAFANA = os.environ.get("GRAFANA_URL", "http://localhost:3000").rstrip("/")
EXPECTED = {
    "collector": int(os.environ.get("EXPECTED_COLLECTORS", "1")),
    "handler": int(os.environ.get("EXPECTED_HANDLERS", "1")),
}


def get_json(url, headers=None):
    with urllib.request.urlopen(urllib.request.Request(url, headers=headers or {}), timeout=10) as response:
        return json.load(response)


def query(expression):
    result = get_json(PROMETHEUS + "/api/v1/query?" + urllib.parse.urlencode({"query": expression}))
    assert result.get("status") == "success", result
    assert result["data"]["resultType"] == "vector", result
    return result["data"]["result"]


def outcome_count(action, outcome):
    result = query(f'sum(app_message_operations_total{{action="{action}",outcome="{outcome}"}})')
    assert len(result) == 1, ("Missing action metric", action, outcome, result)
    return float(result[0]["value"][1])


def targets_ready():
    result = get_json(PROMETHEUS + "/api/v1/targets?state=active")
    assert result.get("status") == "success", result
    targets = result["data"]["activeTargets"]
    for job, expected in EXPECTED.items():
        selected = [target for target in targets if target["labels"].get("job") == job]
        if len(selected) != expected or any(target["health"] != "up" for target in selected):
            return False
        if len({target["scrapeUrl"] for target in selected}) != expected:
            return False
        for target in selected:
            timestamp = re.sub(r"(\.\d{6})\d+", r"\1", target["lastScrape"]).replace("Z", "+00:00")
            last_scrape = datetime.datetime.fromisoformat(timestamp)
            if (datetime.datetime.now(datetime.timezone.utc) - last_scrape).total_seconds() > 45:
                return False
    return True


def main():
    password = os.environ.get("GRAFANA_ADMIN_PASSWORD")
    if not password:
        raise ValueError("Set GRAFANA_ADMIN_PASSWORD to check the provisioned dashboard")
    smoke_test.wait_for(targets_ready, "all application replicas being freshly scraped", timeout=120)
    flags = get_json(PROMETHEUS + "/api/v1/status/flags")
    assert flags.get("status") == "success", flags
    retention = flags["data"]["storage.tsdb.retention.time"]
    assert retention in {"7d", "1w"}, ("Expected seven-day retention", retention)
    outcomes = [
        ("create", "created"), ("create", "existing"), ("update", "updated"), ("update", "missing"),
        ("delete", "completed"), ("read", "found"), ("read", "missing"),
    ]
    baseline = {pair: outcome_count(*pair) for pair in outcomes}
    message_id = smoke_test.ID
    try:
        smoke_test.expect_write("/messages", "POST", {"id": message_id, "msg": "created"})
        smoke_test.wait_for(lambda: smoke_test.has_message("created"), "creation")
        smoke_test.expect_write("/messages", "POST", {"id": message_id, "msg": "duplicate"})
        smoke_test.expect_write("/messages", "PUT", {"id": message_id, "msg": "created"})
        smoke_test.expect_write("/messages", "PUT", {"id": message_id - 1, "msg": "missing"})
        for pair in outcomes[:4]:
            smoke_test.wait_for(lambda pair=pair: outcome_count(*pair) >= baseline[pair] + 1,
                                f"completed {pair} counter", timeout=120)
        assert smoke_test.has_message("created"), "Duplicate create or same-value update changed the value"
        smoke_test.expect_write("/messages/delete", "POST", {"id": message_id})
        smoke_test.wait_for(lambda: smoke_test.has_message(None), "deletion")
        smoke_test.expect_write("/messages/delete", "POST", {"id": message_id})
        for pair in outcomes[4:]:
            smoke_test.wait_for(lambda pair=pair: outcome_count(*pair) >= baseline[pair] + 1,
                                f"completed {pair} counter", timeout=120)
        smoke_test.wait_for(
            lambda: outcome_count("delete", "completed") >= baseline[("delete", "completed")] + 2,
            "missing-ID delete completion counter", timeout=120,
        )

        def pending_cleared():
            results = query("app_read_pending")
            return len(results) == EXPECTED["collector"] and all(float(item["value"][1]) == 0 for item in results)

        smoke_test.wait_for(pending_cleared, "pending-read gauges clearing on every collector")
        samples = query("app_message_operations_total")
        assert len(samples) == 7 * EXPECTED["handler"], ("Missing or unexpected outcome series", samples)
        for sample in samples:
            assert set(sample["metric"]) == {"__name__", "action", "outcome", "application", "job", "instance"}, sample
            assert (sample["metric"]["action"], sample["metric"]["outcome"]) in outcomes, sample
        assert query("http_server_requests_seconds_bucket"), "Missing HTTP histogram"
        assert query("spring_kafka_listener_seconds_bucket"), "Missing Kafka listener histogram"
        assert query("spring_kafka_template_seconds_bucket"), "Missing Kafka producer histogram"
        assert query("hikaricp_connections"), "Missing handler database pool metrics"
        assert smoke_test.request("/actuator/prometheus")[0] == 404, "Management endpoint leaked through the gateway"

        credentials = base64.b64encode(("admin:" + password).encode()).decode()
        headers = {"Authorization": "Basic " + credentials}
        try:
            get_json(GRAFANA + "/api/dashboards/uid/message-services")
        except urllib.error.HTTPError as error:
            assert error.code == 401, ("Unexpected unauthenticated dashboard response", error.code)
        else:
            raise AssertionError("Grafana dashboard is accessible without authentication")
        datasource = get_json(GRAFANA + "/api/datasources/uid/prometheus", headers)
        assert datasource["type"] == "prometheus" and datasource["url"] == "http://prometheus:9090", datasource
        health = get_json(GRAFANA + "/api/datasources/uid/prometheus/health", headers)
        assert health["status"] == "OK", health
        dashboard = get_json(GRAFANA + "/api/dashboards/uid/message-services", headers)
        assert dashboard["meta"]["provisioned"], dashboard["meta"]
        panels = dashboard["dashboard"]["panels"]
        assert panels, "No dashboard panels were provisioned"
        for panel in panels:
            for target in panel.get("targets", []):
                expression = (target["expr"].replace("$__rate_interval", "1m").replace("$__range", "5m")
                              .replace("$application", "collector|handler").replace("$instance", ".*"))
                samples = query(expression)
                if panel["id"] in {1, 4, 5, 6, 10, 11, 12, 13, 16, 18, 19, 20, 22, 23}:
                    assert any(math.isfinite(float(sample["value"][1])) for sample in samples), (
                        "Dashboard panel has no measurable data after traffic", panel["title"], samples,
                    )
        print(f"Metrics smoke test passed: {EXPECTED}, all outcomes, bounded labels, management isolation, "
              f"Grafana provisioning and {len(panels)} panel queries")
    finally:
        try:
            status, _ = smoke_test.request("/messages/delete", "POST", {"id": message_id})
            if status != 202:
                print(f"Cleanup delete was not accepted: status={status}", file=sys.stderr)
        except (OSError, urllib.error.URLError) as error:
            print(f"Cleanup delete could not be queued: {type(error).__name__}", file=sys.stderr)


if __name__ == "__main__":
    main()
