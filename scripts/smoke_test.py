#!/usr/bin/env python3
"""Exercise the HTTP, Kafka and PostgreSQL path of a running stack."""

import json
import os
import random
import time
import urllib.error
import urllib.request

BASE = os.environ.get("BASE_URL", "http://localhost:8080").rstrip("/")
ID = random.SystemRandom().randint(1_000_000_000, 2_000_000_000)


def request(path, method="GET", data=None):
    body = json.dumps(data).encode() if data is not None else None
    headers = {"Content-Type": "application/json"} if body else {}
    req = urllib.request.Request(BASE + path, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=20) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def expect_write(path, method, data):
    status, body = request(path, method, data)
    assert status == 202, (path, status, body)


def wait_for(predicate, description, timeout=60):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = predicate()
            if last:
                return
        except (OSError, ValueError, urllib.error.URLError) as error:
            last = error
        time.sleep(1)
    raise AssertionError(f"Timed out waiting for {description}: {last}")


def has_message(expected):
    status, body = request("/messages/read", "POST", {"id": ID})
    if expected is None:
        return status == 404
    return status == 200 and json.loads(body) == {"id": ID, "msg": expected}


def main():
    wait_for(lambda: request("/v3/api-docs")[0] == 200, "OpenAPI")
    status, _ = request("/messages", "POST", {"msg": "missing id"})
    assert status == 400, status
    try:
        expect_write("/messages", "POST", {"id": ID, "msg": "created"})
        wait_for(lambda: has_message("created"), "creation")
        expect_write("/messages", "PUT", {"id": ID, "msg": "updated"})
        wait_for(lambda: has_message("updated"), "update")
        # Exercise repeated reads through the gateway, including when collectors are scaled.
        for _ in range(10):
            assert has_message("updated")
        expect_write("/messages/delete", "POST", {"id": ID})
        wait_for(lambda: has_message(None), "deletion")
        print("Smoke test passed: OpenAPI, validation, create, read, update, delete")
    finally:
        try:
            request("/messages/delete", "POST", {"id": ID})
        except (OSError, urllib.error.URLError):
            pass


if __name__ == "__main__":
    main()
