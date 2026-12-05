"""Exercise both original local-demo function images on a Rust Docker profile."""

import argparse
from contextlib import closing
import http.client
import json
import time


WORKLOAD = {"input": {"text": "Mela pera mela", "topN": 2}}
EXPECTED_OUTPUT = {
    "wordCount": 3,
    "uniqueWords": 2,
    "averageWordLength": 4.0,
    "topWords": [{"word": "mela", "count": 2}, {"word": "pera", "count": 1}],
}


def request(host, port, method, path, body=None):
    with closing(http.client.HTTPConnection(host, port, timeout=30)) as connection:
        connection.request(
            method,
            path,
            None if body is None else json.dumps(body),
            {"Content-Type": "application/json", "X-Trace-Id": "local-demo-managed"},
        )
        response = connection.getresponse()
        payload = response.read(1024 * 1024)
        return response.status, json.loads(payload) if payload else None


def wait_for_health(host):
    for _ in range(50):
        try:
            if request(host, 28081, "GET", "/actuator/health")[0] == 200:
                return
        except OSError:
            pass
        time.sleep(0.1)
    raise TimeoutError("management health did not become ready")


def read_terminal_result(host, execution_id):
    for _ in range(120):
        status, body = request(host, 28080, "GET", f"/v1/executions/{execution_id}")
        assert status == 200, (status, body)
        if body["status"] not in ("running", "queued"):
            return body
        time.sleep(0.1)
    raise TimeoutError(f"execution {execution_id} did not complete")


def check_function(host, sdk, image):
    name = f"word-stats-{sdk}"
    path = f"/v1/functions/{name}"
    status, body = request(host, 28080, "POST", "/v1/functions", {
        "name": name,
        "image": image,
        "executionMode": "DEPLOYMENT",
        "maxRetries": 0,
        "timeoutMs": 15000,
    })
    assert status == 201, (sdk, status, body)

    status, body = request(host, 28080, "POST", path + ":invoke", WORKLOAD)
    assert status == 200 and body["status"] == "success", (sdk, status, body)
    assert body["output"] == EXPECTED_OUTPUT, (sdk, body)

    status, body = request(host, 28080, "POST", path + ":enqueue", WORKLOAD)
    assert status == 202 and body["status"] == "queued", (sdk, status, body)
    body = read_terminal_result(host, body["executionId"])
    assert body["status"] == "success" and body["output"] == EXPECTED_OUTPUT, (sdk, body)

    status, body = request(host, 28080, "DELETE", path)
    assert status == 204, (sdk, status, body)
    print(f"sdk={sdk} register=201 invoke=200 enqueue=202 asyncResult=200 delete=204")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host")
    parser.add_argument("java_lite_image")
    parser.add_argument("python_image")
    args = parser.parse_args()
    wait_for_health(args.host)
    check_function(args.host, "java-lite", args.java_lite_image)
    check_function(args.host, "python", args.python_image)


if __name__ == "__main__":
    main()
