#!/usr/bin/env python3
"""Chaos test against a LIVE cluster: repeatedly kill -9 the current leader
mid-traffic, verify the cluster keeps accepting linearizable writes, restart
the node, and at the end verify every acknowledged write is present.

Usage (from the repo root, cluster already running):
    ./scripts/start_cluster.sh 5
    python3 scripts/chaos_failover.py --rounds 5 --keys-per-round 30

Only uses the mini-etcd-cli binary + POSIX signals; no python deps.
"""

import argparse
import os
import re
import signal
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CLI = os.path.join(ROOT, "build", "mini-etcd-cli")
BIN = os.path.join(ROOT, "build", "mini-etcd")


def sh(args, timeout=15):
    return subprocess.run(args, capture_output=True, text=True, timeout=timeout)


def endpoints(n):
    return ",".join(f"127.0.0.1:{6000 + i}" for i in range(1, n + 1))


def cli(eps, *args, timeout=15):
    return sh([CLI, "--endpoints", eps, *args], timeout=timeout)


def find_leader(eps, n):
    """Returns (node_index, leader_line) or (None, None)."""
    out = cli(eps, "status").stdout
    for line in out.splitlines():
        m = re.match(r"127\.0\.0\.1:(\d+)\s+id=(\d+)\s+leader\b", line)
        if m:
            return int(m.group(2)), line
    return None, None


def put_must_succeed(eps, key, value, deadline_s=20):
    start = time.time()
    while time.time() - start < deadline_s:
        r = cli(eps, "put", key, value)
        if r.returncode == 0:
            return time.time() - start
        time.sleep(0.3)
    raise SystemExit(f"FATAL: put {key} not accepted within {deadline_s}s")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--nodes", type=int, default=5)
    ap.add_argument("--rounds", type=int, default=5)
    ap.add_argument("--keys-per-round", type=int, default=30)
    args = ap.parse_args()

    eps = endpoints(args.nodes)
    cluster = ",".join(f"{i}=127.0.0.1:{6000+i}:{7000+i}" for i in range(1, args.nodes + 1))
    acked = {}

    for rnd in range(1, args.rounds + 1):
        leader, line = None, None
        for _ in range(50):
            leader, line = find_leader(eps, args.nodes)
            if leader:
                break
            time.sleep(0.2)
        if not leader:
            raise SystemExit("FATAL: no leader found")
        print(f"[round {rnd}] leader is node {leader}")

        # Traffic before the kill.
        for k in range(args.keys_per_round // 2):
            key, val = f"chaos-{rnd}-{k}", f"v{rnd}.{k}"
            put_must_succeed(eps, key, val)
            acked[key] = val

        # kill -9 the leader.
        pidfile = os.path.join(ROOT, "data", f"n{leader}.pid")
        with open(pidfile) as f:
            pid = int(f.read().strip())
        os.kill(pid, signal.SIGKILL)
        print(f"[round {rnd}] SIGKILL leader node {leader} (pid {pid})")

        # Cluster must fail over and keep acking writes.
        t = put_must_succeed(eps, f"chaos-{rnd}-post-kill", f"alive-{rnd}")
        acked[f"chaos-{rnd}-post-kill"] = f"alive-{rnd}"
        print(f"[round {rnd}] first write after kill acked in {t:.2f}s")

        for k in range(args.keys_per_round // 2, args.keys_per_round):
            key, val = f"chaos-{rnd}-{k}", f"v{rnd}.{k}"
            put_must_succeed(eps, key, val)
            acked[key] = val

        # Restart the killed node; it recovers from disk and catches up.
        log = open(os.path.join(ROOT, "logs", f"n{leader}.log"), "ab")
        proc = subprocess.Popen(
            [BIN, "--id", str(leader), "--cluster", cluster,
             "--data-dir", os.path.join(ROOT, "data", f"n{leader}")],
            stdout=log, stderr=log)
        with open(pidfile, "w") as f:
            f.write(str(proc.pid))
        print(f"[round {rnd}] restarted node {leader} (pid {proc.pid})")
        time.sleep(1.0)

    # Every acknowledged write must be readable (linearizable reads).
    print(f"verifying {len(acked)} acknowledged writes...")
    missing = 0
    for key, val in acked.items():
        r = cli(eps, "get", key)
        if r.returncode != 0 or r.stdout.strip() != val:
            print(f"  MISSING/WRONG: {key} -> {r.stdout.strip()!r} (want {val!r})")
            missing += 1
    if missing:
        raise SystemExit(f"FAIL: {missing}/{len(acked)} acknowledged writes lost")
    print(f"PASS: all {len(acked)} acknowledged writes survived "
          f"{args.rounds} leader kills. zero data loss.")


if __name__ == "__main__":
    main()
