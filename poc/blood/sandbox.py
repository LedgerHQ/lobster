"""Run the original Rust study's local k6 suite on Linux. No staging traffic."""
# SPDX-License-Identifier: Apache-2.0

import argparse
import hashlib
import json
import os
from contextlib import contextmanager
from pathlib import Path
import socket
import subprocess
import time
import urllib.request


INPUTS = {
    "bench.js": "98aaf57cc6a63ae4d0d144404a9ed4149e3f00f9753ccfd049fa6f2f754be087",
    "lobster-direct.toml": "6154cc62f3697247c030da0d986191f64a25886bfa036605d27ee917ce6bf115",
    "mock-rpc-linux": "82c0615c1dc9e29601a735dff475c976a84b39b4dfbc23165f9cfeb3450de4c7",
}
CASES = [("small", 64), ("medium", 64), ("large", 32), ("batch10", 64), ("mixed", 64)]
URL = "http://127.0.0.1:18082/"


def probe(url, payload):
    req = urllib.request.Request(url, data=json.dumps(payload, separators=(",", ":")).encode(),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as response:
        data = json.load(response)
        if response.status != 200 or isinstance(data, list) != isinstance(payload, list):
            raise RuntimeError(f"Invalid status or batch shape from {url}")
    items = data if isinstance(data, list) else [data]
    calls = payload if isinstance(payload, list) else [payload]
    if (any(r.get("jsonrpc") != "2.0" or "result" not in r or "error" in r for r in items)
            or sorted(r["id"] for r in items) != sorted(c["id"] for c in calls)):
        raise RuntimeError(f"Invalid JSON-RPC response from {url}")
    return sorted(items, key=lambda r: r["id"])


def preflight(name):
    # Compare complete results with the mock outside k6. Batch order is unconstrained.
    small = {"jsonrpc": "2.0", "method": "eth_blockNumber", "params": [], "id": 1}
    payloads = [
        small,
        dict(small, method="eth_getBlockByNumber", params=["latest", True]),
        dict(small, method="eth_getLogs", params=[{"fromBlock": "0x13c6b00", "toBlock": "latest"}]),
        [dict(small, id=i) for i in range(1, 11)],
    ]
    for payload in payloads:
        if probe(URL, payload) != probe("http://127.0.0.1:19900/", payload):
            raise RuntimeError(f"{name}: body differs from mock for {payload}")


@contextmanager
def server(command, port, log):
    with log.open("x") as output, subprocess.Popen(
        command, stdout=output, stderr=subprocess.STDOUT
    ) as child:
        try:
            deadline = time.monotonic() + 30
            while child.poll() is None and time.monotonic() < deadline:
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=1):
                        break
                except OSError:
                    time.sleep(0.1)
            else:
                raise RuntimeError(f"Server did not start. See {log}")
            yield child
        finally:
            child.terminate()
            try:
                child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                child.kill()


def cpu(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().split()
    return (int(fields[13]) + int(fields[14])) / os.sysconf("SC_CLK_TCK")


def memory(pid):
    status = Path(f"/proc/{pid}/status").read_text().splitlines()
    kib = {line.split(":")[0]: int(line.split()[1]) for line in status
           if line.startswith(("VmRSS:", "VmHWM:"))}
    return kib["VmRSS"] / 1024, kib["VmHWM"] / 1024


def measure(harness, output, proxy, scenario, vus, seconds):
    summary = output / f"{scenario}-{seconds}s.json"
    env = dict(os.environ, TARGET_URL=URL, SCENARIO=scenario, VUS=str(vus), DURATION=f"{seconds}s")
    command = ["k6", "run", "--no-usage-report", "--quiet",
               "--summary-trend-stats=avg,min,med,max,p(90),p(95),p(99)",
               f"--summary-export={summary}", str(harness / "bench.js")]
    samples = []
    before = cpu(proxy.pid)
    with subprocess.Popen(command, env=env, stdout=subprocess.DEVNULL) as k6:
        while k6.poll() is None:
            if proxy.poll() is not None:
                k6.terminate()
                raise RuntimeError(f"Proxy stopped during {scenario}")
            samples.append(memory(proxy.pid)[0])
            time.sleep(0.05)
        if k6.returncode:
            raise RuntimeError(f"k6 failed during {scenario}")
    cores = (cpu(proxy.pid) - before) / seconds
    end, high_water = memory(proxy.pid)
    metrics = json.loads(summary.read_text())["metrics"]
    checks = metrics["checks"]
    if (checks["fails"] or metrics["http_req_failed"]["value"] or
            checks["passes"] != metrics["http_reqs"]["count"] or not checks["passes"]):
        raise RuntimeError(f"Invalid run: {summary} {checks}")
    duration = metrics["http_req_duration"]
    return (f"{scenario},{vus},{checks['passes']},{metrics['http_reqs']['rate']:.1f},"
            f"{duration['med']:.3f},{duration['p(99)']:.3f},{cores:.2f},"
            f"{max(samples):.1f},{end:.1f},{high_water:.1f}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new directory for logs and k6 summaries")
    parser.add_argument("--harness", type=Path, default=Path.home() / "bench-harness")
    parser.add_argument("--rust", type=Path, default=Path.home() / "lobster-rust-poc/target/release/lobster-rs")
    parser.add_argument("--scala", type=Path, default=Path.home() / "lobster-bench/target/lobster-uber.jar")
    parser.add_argument("--blood", type=Path, default=Path.cwd() / "lobster-blood")
    args = parser.parse_args()
    for name, expected in INPUTS.items():
        if hashlib.sha256((args.harness / name).read_bytes()).hexdigest() != expected:
            raise RuntimeError(f"Unexpected harness input: {name}")
    for port in [19900, 18082, 18182]:
        with socket.socket() as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("127.0.0.1", port))
    proxies = {
        "rust": [args.rust.resolve(strict=True)],
        "scala": ["java", "-Xms2g", "-Xmx4g", "-XX:+AlwaysPreTouch", "-jar", args.scala.resolve(strict=True)],
        "blood": [args.blood.resolve(strict=True)],
    }
    args.output.mkdir()
    mock = [args.harness / "mock-rpc-linux", "-addr", "127.0.0.1:19900"]
    with server(mock, 19900, args.output / "mock.log"):
        print("proxy,scenario,vus,requests,req_s,p50_ms,p99_ms,cores,max_sample_mib,end_mib,lifetime_hwm_mib", flush=True)
        for name, command in proxies.items():
            output = args.output / name
            output.mkdir()
            with server(command + [args.harness / "lobster-direct.toml"], 18082, output / "proxy.log") as proxy:
                preflight(name)
                for scenario, vus in CASES:
                    measure(args.harness, output, proxy, scenario, vus, 5)
                    row = measure(args.harness, output, proxy, scenario, vus, 10)
                    print(f"{name},{row}", flush=True)


if __name__ == "__main__":
    main()
