"""Measure real server processes. Usage: run.py FLUXMQ FLUXMQ_LOAD [ROUNDS] [SECONDS]

Prints the median of several rounds. Every server uses a new temporary directory.
Client and server share one machine, so these numbers only compare versions of FluxMQ.
"""

from pathlib import Path
import statistics
import subprocess
import sys
import tempfile

SERVER, LOAD = sys.argv[1:3]
ROUNDS = int(sys.argv[3]) if len(sys.argv) > 3 else 3
SECONDS = sys.argv[4] if len(sys.argv) > 4 else "0.7"

# Storage, operation, clients, record bytes, connection use.
WORKLOADS = [
    ("memory", "append", 1, 100, "keep"),
    ("memory", "append", 4, 100, "keep"),
    ("memory", "append", 1, 100, "reconnect"),
    ("disk", "append", 1, 100, "keep"),
    ("disk", "append", 4, 100, "keep"),
    ("disk", "append", 1, 65536, "keep"),
    ("disk", "read", 1, 100, "keep"),
    ("disk", "read", 4, 100, "keep"),
    ("disk", "read", 1, 65536, "keep"),
    ("replicated", "append", 1, 100, "keep"),
    ("replicated", "append", 4, 100, "keep"),
    ("replicated", "append", 1, 65536, "keep"),
]


def start(servers, *args):
    server = subprocess.Popen([SERVER, "serve", "0", *map(str, args)],
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    servers.append(server)
    return int(server.stdout.readline().split(b":")[1])


def measure(storage, operation, clients, size, connection):
    servers = []
    with tempfile.TemporaryDirectory() as root:
        try:
            if storage == "memory":
                port = start(servers)
            elif storage == "disk":
                port = start(servers, "--data-dir", Path(root, "disk"))
            else:
                peer = start(servers, "--data-dir", Path(root, "follower"), "--follower", "orders")
                port = start(servers, "--data-dir", Path(root, "leader"), "--leader", "orders", peer)
            if storage != "replicated":
                subprocess.run([SERVER, "create", str(port), "orders"], check=True, stdout=subprocess.DEVNULL)
            result = subprocess.run([LOAD, str(port), "orders", operation, str(clients), str(size),
                                     SECONDS, connection], check=True, capture_output=True, text=True)
            return [float(value) for value in result.stdout.split()]
        except subprocess.CalledProcessError as error:
            sys.exit(f"{storage} {operation}: {error.stderr}")
        finally:
            for server in servers:
                server.kill()
                server.wait()
                server.stdout.close()


print("| Storage | Operation | Clients | Bytes | Connection | Ops/s | p50 µs | p99 µs |")
print("|---|---|---|---|---|---|---|---|")
for workload in WORKLOADS:
    rounds = [measure(*workload) for _ in range(ROUNDS)]
    rate, median, tail = (statistics.median(column) for column in zip(*rounds))
    print("|", " | ".join(map(str, workload)), f"| {rate:,.0f} | {median:,.0f} | {tail:,.0f} |", flush=True)
