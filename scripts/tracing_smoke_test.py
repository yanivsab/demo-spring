#!/usr/bin/env python3
"""Verify exported HTTP/Kafka traces for all four actions on a running stack."""

import json
import os
import re
import sys
import urllib.error
import urllib.request

import smoke_test

ZIPKIN = os.environ.get("ZIPKIN_URL", "http://localhost:9411").rstrip("/")


def traced_request(path, method, data, expected_status):
    request = urllib.request.Request(
        smoke_test.BASE + path,
        data=json.dumps(data).encode(),
        headers={"Content-Type": "application/json"},
        method=method,
    )
    try:
        response = urllib.request.urlopen(request, timeout=20)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        body = response.read().decode()
        assert response.status == expected_status, (path, response.status, body)
        trace_id = response.headers.get("X-Trace-Id", "")
        assert re.fullmatch(r"[0-9a-f]{32}", trace_id), (path, "Invalid X-Trace-Id", trace_id)
        return trace_id, body


def fetch_trace(trace_id):
    try:
        with urllib.request.urlopen(f"{ZIPKIN}/api/v2/trace/{trace_id}", timeout=10) as response:
            spans = json.load(response)
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return []
        raise
    assert isinstance(spans, list), ("Invalid Zipkin trace response", spans)
    assert all(span.get("traceId") == trace_id for span in spans), spans
    return spans


def matching_spans(spans, service, kind, topic=None):
    return [
        span for span in spans
        if span.get("localEndpoint", {}).get("serviceName") == service
        and span.get("kind") == kind
        and (topic is None or topic in span.get("name", "") or topic in span.get("tags", {}).values())
    ]


def wait_for_trace(trace_id, topic, read=False):
    def complete():
        spans = fetch_trace(trace_id)
        hops = [
            matching_spans(spans, "message-collector", "SERVER"),
            matching_spans(spans, "message-collector", "PRODUCER", topic),
            matching_spans(spans, "message-handler", "CONSUMER", topic),
        ]
        if read:
            hops.extend([
                matching_spans(spans, "message-handler", "PRODUCER", "message-read-replies"),
                matching_spans(spans, "message-collector", "CONSUMER", "message-read-replies"),
            ])
        if not all(hops):
            return False
        for parents, children in zip(hops, hops[1:]):
            parent_ids = {span["id"] for span in parents}
            if not any(child.get("parentId") in parent_ids for child in children):
                return False
        return True

    smoke_test.wait_for(complete, f"connected {topic} trace {trace_id}")
    print(f"{topic}: connected distributed trace {trace_id}")


def main():
    smoke_test.wait_for(lambda: smoke_test.request("/v3/api-docs")[0] == 200, "OpenAPI")
    message_id = smoke_test.ID
    try:
        trace, _ = traced_request("/messages", "POST", {"id": message_id, "msg": "created"}, 202)
        wait_for_trace(trace, "message-create")
        smoke_test.wait_for(lambda: smoke_test.has_message("created"), "creation")

        trace, _ = traced_request("/messages", "PUT", {"id": message_id, "msg": "updated"}, 202)
        wait_for_trace(trace, "message-update")
        smoke_test.wait_for(lambda: smoke_test.has_message("updated"), "update")

        trace, body = traced_request("/messages/read", "POST", {"id": message_id}, 200)
        assert json.loads(body) == {"id": message_id, "msg": "updated"}, body
        wait_for_trace(trace, "message-read", read=True)

        trace, _ = traced_request("/messages/delete", "POST", {"id": message_id}, 202)
        wait_for_trace(trace, "message-delete")
        smoke_test.wait_for(lambda: smoke_test.has_message(None), "deletion")

        trace, _ = traced_request("/messages/read", "POST", {"id": message_id}, 404)
        wait_for_trace(trace, "message-read", read=True)
        trace, _ = traced_request("/messages", "POST", {"msg": "missing id"}, 400)
        smoke_test.wait_for(
            lambda: bool(matching_spans(fetch_trace(trace), "message-collector", "SERVER")),
            f"validation trace {trace}",
        )
        print("Tracing smoke test passed: all actions, connected Kafka hops, missing read, validation")
    finally:
        try:
            status, _ = smoke_test.request("/messages/delete", "POST", {"id": message_id})
            if status != 202:
                print(f"Cleanup delete was not accepted: status={status}", file=sys.stderr)
        except (OSError, urllib.error.URLError) as error:
            print(f"Cleanup delete could not be queued: {type(error).__name__}", file=sys.stderr)


if __name__ == "__main__":
    main()
