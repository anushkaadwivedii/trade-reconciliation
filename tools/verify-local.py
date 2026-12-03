#!/usr/bin/env python3
"""Run a seeded end-to-end demo against existing services and interrupt the worker."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import signal
import socket
import subprocess
import time
import urllib.error
import urllib.request

parser = argparse.ArgumentParser()
parser.add_argument("--seed", type=int, default=42)
parser.add_argument("--count", type=int, default=100)
parser.add_argument("--fault-rate", default="0.2")
parser.add_argument("--restarts", type=int, default=3)
parser.add_argument("--output", default="artifacts/verification")
args = parser.parse_args()
root = Path(__file__).resolve().parent.parent
output = (root / args.output).resolve()
output.mkdir(parents=True, exist_ok=True)
dll = root / "src/TradeReconciliation.Platform/bin/Release/net10.0/TradeReconciliation.Platform.dll"
if not dll.exists():
    raise SystemExit("Build the solution in Release mode first.")
with socket.socket() as bound:
    bound.bind(("127.0.0.1", 0))
    port = bound.getsockname()[1]
env = dict(os.environ, ASPNETCORE_URLS=f"http://127.0.0.1:{port}")
base = env["ASPNETCORE_URLS"]
processes = []
handles = []
def start(command, suffix=""):
    handle = (output / f"{command}{suffix}.log").open("w")
    handles.append(handle)
    process = subprocess.Popen(["dotnet", str(dll), command], cwd=root / "src/TradeReconciliation.Platform",
        env=env, stdout=handle, stderr=subprocess.STDOUT)
    processes.append(process)
    return process
def get(path):
    with urllib.request.urlopen(base + path, timeout=5) as response:
        return response.read()
def wait_for(condition, description):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        for process in processes:
            if process.poll() is not None and process.returncode != -signal.SIGKILL:
                raise RuntimeError(f"Service exited ({process.returncode}). Inspect {output}.")
        try:
            if condition():
                return
        except (urllib.error.URLError, TimeoutError):
            pass
        time.sleep(.1)
    raise TimeoutError(description)
def run(*command):
    subprocess.run(["dotnet", str(dll), *command], cwd=root, env=env, check=True, timeout=90)
try:
    start("serve")
    start("normalizer")
    worker = start("worker")
    wait_for(lambda: json.loads(get("/health"))["status"] == "healthy", "API startup")
    assert b"Trade Reconciliation" in get("/")
    assert b"EventSource" in get("/dashboard.js")
    simulation = subprocess.Popen(["dotnet", str(dll), "simulate", "--seed", str(args.seed),
        "--count", str(args.count), "--fault-rate", args.fault_rate, "--output", str(output / "simulation")],
        cwd=root, env=env)
    for index in range(args.restarts):
        time.sleep(.7)
        worker.kill()
        worker.wait(timeout=10)
        worker = start("worker", str(index + 1))
    assert simulation.wait(timeout=90) == 0
    faults = [json.loads(line) for line in (output / "simulation/injected_faults.jsonl").read_text().splitlines()]
    expected_count = 3 * args.count + sum(x["type"] == "CORRECTION" for x in faults)
    wait_for(lambda: len(json.loads(get("/events"))) == expected_count, "All simulated events saved")
    def caught_up():
        return all(b["status"] in ("AutoResolved", "Acknowledged")
                   for b in json.loads(get("/breaks")) if b["type"] != "DUPLICATE")
    wait_for(caught_up, "Watermarks and break resolutions")
    before = get("/positions")
    run("rebuild")
    assert before == get("/positions")
    assert json.loads(get("/positions?asOf=2020-01-01T00:00:00Z")) == []
    assert b"reconflow_events" in get("/metrics")
    run("evaluate", "--input", str(output / "simulation"), "--output", str(output / "results.md"))
    summary = {
        "seed": args.seed, "trades": args.count, "fault_rate": args.fault_rate,
        "forced_worker_kills": args.restarts, "stored_events": expected_count,
        "position_rebuild_identical": True, "event_log_sha256": hashlib.sha256(get("/events")).hexdigest(),
        "platform": platform.platform(), "processor": platform.processor(),
        "command": " ".join(["python3", "tools/verify-local.py", *os.sys.argv[1:]])
    }
    (output / "verification.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))
finally:
    for process in reversed(processes):
        if process.poll() is None:
            process.send_signal(signal.SIGTERM)
            try:
                process.wait(timeout=35)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
    for handle in handles:
        handle.close()
