#!/usr/bin/env python3
"""Run the same three-voter Raft benchmark in both transport orders."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import statistics
import subprocess
import time


# Match the leader's completed-work metrics, emitted after all client threads join.
RESULT = re.compile(r"benchmark result: commits=(\d+) elapsed_us=(\d+) p99_us=(\d+)")
# Match process-wide counters for the same workload window.
USAGE = re.compile(r"benchmark leader usage: cpu_us=(\d+) voluntary_switches=(\d+) involuntary_switches=(\d+)")


def wait_for_voters(followers, ports, protocol):
    """Verify the chosen transport is listening on both follower ports."""
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if any(follower.poll() is not None for follower in followers):
            raise RuntimeError("A follower exited during setup. See its log.")
        sockets = subprocess.check_output(["ss", "-H", "-lntu"], text=True).splitlines()
        local_ports = {fields[4].rpartition(":")[2] for fields in (line.split() for line in sockets)
                       if fields[0] == protocol}
        if all(str(port) in local_ports for port in ports):
            return
        time.sleep(0.05)
    raise TimeoutError(f"Both {protocol.upper()} follower listeners must be ready before starting the leader")


def run_arm(binary, transport, arm, ports, duration, rate, clients, payload, settings):
    """Launch fresh voters, archive their logs, and score completed writes with leader resource use."""
    arm.mkdir()
    endpoints = [f"127.0.0.1:{port}" for port in ports]
    environment = dict(os.environ, **settings)
    followers = []
    try:
        for voter in (2, 3):
            with (arm / f"voter-{voter}.log").open("w") as output:
                follower = subprocess.Popen([binary, str(voter), endpoints[voter - 1], str(duration + 30)],
                                            cwd=arm, stdout=output, stderr=subprocess.STDOUT, env=environment)
                followers.append(follower)
        wait_for_voters(followers, ports[1:], "udp" if transport == "msquic" else "tcp")
        leader_args = [binary, "1", endpoints[0], str(duration), str(rate), str(clients),
                       str(payload), *endpoints[1:]]
        with (arm / "voter-1.log").open("w") as output:
            subprocess.run(leader_args, cwd=arm, stdout=output, stderr=subprocess.STDOUT,
                           env=environment, check=True, timeout=duration + 25)
        log = (arm / "voter-1.log").read_text()
        commits, elapsed, p99 = map(int, RESULT.search(log).groups())
        cpu, voluntary, involuntary = map(int, USAGE.search(log).groups())
        if not commits or any(follower.poll() is not None for follower in followers):
            raise RuntimeError("The leader must complete writes while both follower processes are alive")
        return {"commits": commits, "commits_per_second": commits * 1_000_000 / elapsed, "p99_us": p99,
                "leader_cpu_us_per_commit": cpu / commits, "leader_voluntary_switches_per_commit": voluntary / commits,
                "leader_involuntary_switches_per_commit": involuntary / commits}
    finally:
        for follower in followers:
            if follower.poll() is None:
                follower.terminate()
        for follower in followers:
            try:
                follower.wait(timeout=5)
            except subprocess.TimeoutExpired:
                follower.kill()
                follower.wait()


def summarize(arms):
    """Report the per-transport mean and sample standard deviation over independent arms."""
    summary = {}
    for transport in dict.fromkeys(arm["transport"] for arm in arms):
        selection = [arm["result"] for arm in arms if arm["transport"] == transport]
        summary[transport] = {
            name: {"mean": statistics.mean(values), "sample_sd": statistics.stdev(values) if len(values) > 1 else None}
            for name, values in ((name, [sample[name] for sample in selection]) for name in selection[0])
        }
    return summary


def main():
    """Record exact binaries and settings, then drive baseline or alternating paired arms."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--asio", type=Path, required=True)
    parser.add_argument("--quic", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--repeat", type=int, default=3, help="Pairs in each benchmark, alternating AB and BA")
    parser.add_argument("--duration", type=int, default=15)
    parser.add_argument("--rate", type=int, default=15000)
    parser.add_argument("--clients", type=int, default=4)
    parser.add_argument("--payload", type=int, default=1024)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--stream-gap", type=int, default=0)
    parser.add_argument("--stream-bytes", type=int, default=0)
    parser.add_argument("--port-base", type=int, default=25440)
    args = parser.parse_args()
    if args.repeat < 1 or args.duration < 1 or not 1024 <= args.port_base <= 65533:
        parser.error("Use positive repeats and duration and an unprivileged three-port range")
    binaries = {"asio": args.asio.resolve(strict=True)}
    if args.quic:
        binaries["msquic"] = args.quic.resolve(strict=True)
    settings = {"NURAFT_BENCH_NETWORK_WORKERS": str(args.workers), "NURAFT_BENCH_STREAM_GAP": str(args.stream_gap),
                "NURAFT_BENCH_STREAM_BYTES": str(args.stream_bytes)}
    args.output.mkdir(parents=True)
    evidence = {"binaries": {name: hashlib.sha256(binary.read_bytes()).hexdigest() for name, binary in binaries.items()},
                "duration": args.duration, "target_writes_per_second": args.rate, "clients": args.clients,
                "payload": args.payload, "transport_settings": settings, "kernel": os.uname().release,
                "tls_certificate": os.environ.get("NURAFT_BENCH_TLS_CERT"),
                "arms": []}
    for pair in range(args.repeat):
        order = list(binaries) if pair % 2 == 0 else list(reversed(binaries))
        for transport in order:
            arm = args.output / f"{len(evidence['arms']) + 1:02d}-{transport}"
            ports = list(range(args.port_base, args.port_base + 3))
            result = run_arm(binaries[transport], transport, arm.resolve(), ports, args.duration, args.rate,
                             args.clients, args.payload, settings)
            evidence["arms"].append({"transport": transport, "result": result})
            evidence["summary"] = summarize(evidence["arms"])
            (args.output / "results.json").write_text(json.dumps(evidence, indent=2) + "\n")
            print(arm, result, flush=True)


if __name__ == "__main__":
    main()
