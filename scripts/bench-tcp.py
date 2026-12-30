"""Run identical TCP loads against isolated local broker processes on Linux."""

import argparse
import json
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def config(broker, version, port):
    if broker == "mosquitto":
        return f"""listener {port} 127.0.0.1
allow_anonymous true
persistence false
"""
    return f"""id = 0
[router]
id = 0
max_connections = 256
max_outgoing_packet_count = 200
max_segment_size = 262144
max_segment_count = 4
[{version}.bench]
name = "bench"
listen = "127.0.0.1:{port}"
next_connection_delay_ms = 0
[{version}.bench.connections]
connection_timeout_ms = 5000
max_payload_size = 4096
max_inflight_count = 100
dynamic_filters = true
"""


def ready(process, port):
    # Check the actual listening socket, without consuming a connection slot.
    deadline = time.monotonic() + 5
    while process.poll() is None and time.monotonic() < deadline:
        try:
            sockets = {
                str(fd.readlink()) for fd in Path(f"/proc/{process.pid}/fd").iterdir()
            }
        except FileNotFoundError:
            # Startup can close a descriptor while it is being enumerated.
            time.sleep(0.02)
            continue
        for line in Path("/proc/net/tcp").read_text().splitlines()[1:]:
            fields = line.split()
            if (
                fields[1] == f"0100007F:{port:04X}"
                and fields[3] == "0A"
                and f"socket:[{fields[9]}]" in sockets
            ):
                return True
        time.sleep(0.02)
    return False


def run(name, binary, version, args, directory):
    path = directory / ("broker.conf" if name == "mosquitto" else "broker.toml")
    command = [binary, "-c", path]
    if name != "mosquitto":
        command.append("-q")
    for _ in range(4):
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            port = reservation.getsockname()[1]
            path.write_text(config(name, version, port))
        with tempfile.TemporaryFile(mode="w+") as log:
            process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
            try:
                if not ready(process, port):
                    log.seek(0)
                    output = log.read()
                    if "address already in use" in output.lower():
                        continue
                    raise RuntimeError(f"{name} did not start\n{output}")
                workload = [
                    args.driver,
                    version,
                    f"127.0.0.1:{port}",
                    str(process.pid),
                    args.mode,
                ]
                try:
                    result = subprocess.check_output(workload, timeout=100)
                except subprocess.SubprocessError:
                    log.seek(0)
                    print(log.read(), file=sys.stderr)
                    raise
                return json.loads(result)
            finally:
                process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
    raise RuntimeError("could not allocate a loopback port")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", default="target/release/rumqttd")
    parser.add_argument("--driver", default="target/release/tcp")
    parser.add_argument("--upstream", metavar="BINARY")
    parser.add_argument("--mosquitto", action="store_true")
    parser.add_argument("--mode", choices=("smoke", "full", "churn"), default="full")
    parser.add_argument("--repeats", type=int, default=1)
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("--repeats must be positive")
    brokers = [("rumqttd-next", args.broker)]
    if args.upstream:
        brokers.append(("upstream", args.upstream))
    if args.mosquitto:
        brokers.append(("mosquitto", "mosquitto"))
    with tempfile.TemporaryDirectory() as directory:
        for repeat in range(1, args.repeats + 1):
            for version in ("v4", "v5"):
                for name, binary in brokers:
                    print(f"Sample {repeat} {version} {name}", file=sys.stderr)
                    data = run(name, binary, version, args, Path(directory))
                    print(
                        json.dumps(
                            dict(
                                broker=name,
                                version=version,
                                repeat=repeat,
                                mode=args.mode,
                                **data,
                            )
                        ),
                        flush=True,
                    )
            brokers.append(brokers.pop(0))


if __name__ == "__main__":
    main()
