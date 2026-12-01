"""Exercise the gated rollout over HTTP on a locally running app."""
import argparse
from urllib.error import HTTPError
from urllib.request import Request, urlopen
import json


def exercise(port):
    base = f"http://127.0.0.1:{port}/rollout"

    def call(method, path, expected=200, payload=None):
        data = None if payload is None else json.dumps(payload).encode()
        headers = {} if data is None else {"Content-Type": "application/json"}
        try:
            response = urlopen(Request(base + path, data=data, headers=headers, method=method), timeout=5)
        except HTTPError as error:
            response = error
        with response:
            if response.status != expected:
                raise RuntimeError(f"{method} {path} returned {response.status}, expected {expected}")
            body = response.read()
            return json.loads(body) if body else None

    batch = call("POST", "", 201, {"value":"sampling=20s","pilotSite":"LAB",
                  "gate":{"minNodes":2,"minRequests":100,"maxErrorBps":200}})["batch"]
    for node in ("NODE-A","NODE-B"):
        call("PUT",f"/{batch}/receipt",204,{"node":node,"site":"LAB"})
    call("POST",f"/{batch}/promote",409)
    waiting = call("GET",f"/{batch}/gate")
    call("PUT",f"/{batch}/telemetry/LOW-N",payload={"node":"NODE-A","requests":50,"errors":3})
    blocked = call("PUT",f"/{batch}/telemetry/BASELINE",
                   payload={"node":"NODE-B","requests":50,"errors":0})
    call("POST",f"/{batch}/promote",409)
    ready = call("PUT",f"/{batch}/telemetry/RECOVERY",
                 payload={"node":"NODE-B","requests":50,"errors":0})
    if [r["status"] for r in (waiting, blocked, ready)] != ["WAITING","BLOCKED","READY"]:
        raise RuntimeError("Unexpected gate decisions")
    for row in (waiting,blocked,ready):
        print(row["status"], "requests=",row["requests"], "errorBps=",row["errorBps"])
    print("PROMOTION", call("POST",f"/{batch}/promote")["state"])
    print("ROLLBACK", call("POST",f"/{batch}/revoke")["state"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port",type=int,default=8080)
    exercise(parser.parse_args().port)
