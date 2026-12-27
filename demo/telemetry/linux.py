#!/usr/bin/env python3
"""Linux host telemetry collector matching demo/telemetry/windows.ps1."""

import argparse
import json
import math
import os
import socket
import sys
import time
import urllib.error
import urllib.request

SKIP_FS_TYPES = {
    "autofs",
    "bpf",
    "cgroup",
    "cgroup2",
    "configfs",
    "debugfs",
    "devpts",
    "devtmpfs",
    "efivarfs",
    "fusectl",
    "hugetlbfs",
    "mqueue",
    "nsfs",
    "overlay",
    "proc",
    "pstore",
    "ramfs",
    "securityfs",
    "squashfs",
    "sysfs",
    "tmpfs",
    "tracefs",
}


def read_cpu():
    with open("/proc/stat", "r", encoding="utf-8") as f:
        parts = f.readline().split()
    if not parts or parts[0] != "cpu":
        return None
    vals = [int(x) for x in parts[1:]]
    idle = vals[3] + (vals[4] if len(vals) > 4 else 0)  # idle + iowait
    total = sum(vals)
    return idle, total


def read_memory():
    info = {}
    with open("/proc/meminfo", "r", encoding="utf-8") as f:
        for line in f:
            key, rest = line.split(":", 1)
            if key in ("MemTotal", "MemAvailable"):
                info[key] = int(rest.split()[0]) * 1024.0
    total = info.get("MemTotal", 0.0)
    avail = info.get("MemAvailable")
    if total <= 0.0 or avail is None:
        return None
    used = max(0.0, total - avail)
    return total, used, (100.0 * used / total)


def read_disk_space():
    out = []
    seen_devs = set()
    with open("/proc/mounts", "r", encoding="utf-8") as f:
        for line in f:
            parts = line.split()
            if len(parts) < 3:
                continue
            dev, mount, fstype = parts[0], parts[1].replace("\\040", " "), parts[2]
            if not dev.startswith("/dev/") or fstype in SKIP_FS_TYPES:
                continue
            try:
                st = os.stat(mount)
                if st.st_dev in seen_devs:
                    continue
                seen_devs.add(st.st_dev)
                vfs = os.statvfs(mount)
            except OSError:
                continue
            total = float(vfs.f_blocks * vfs.f_frsize)
            free = float(vfs.f_bavail * vfs.f_frsize)
            if total > 0.0:
                used = max(0.0, total - free)
                out.append((mount, total, used, 100.0 * used / total))
    return out


def read_disk_io():
    block_devs = set(os.listdir("/sys/block")) if os.path.isdir("/sys/block") else set()
    stats = {}
    with open("/proc/diskstats", "r", encoding="utf-8") as f:
        for line in f:
            parts = line.split()
            if len(parts) < 10:
                continue
            name = parts[2]
            if block_devs and name not in block_devs:
                continue
            if name.startswith(("loop", "ram", "zram")):
                continue
            sectors_read = int(parts[5])
            sectors_written = int(parts[9])
            stats[name] = (sectors_read * 512, sectors_written * 512)
    return stats


def read_network():
    stats = {}
    with open("/proc/net/dev", "r", encoding="utf-8") as f:
        for line in f.readlines()[2:]:
            if ":" not in line:
                continue
            iface, rest = line.split(":", 1)
            iface = iface.strip()
            if iface == "lo" or iface.startswith(("veth", "br-", "docker")):
                continue
            cols = rest.split()
            if len(cols) >= 9:
                stats[iface] = (int(cols[0]), int(cols[8]))  # rx_bytes, tx_bytes
    return stats


def make_metric(name, value, timestamp_ms, host, source, extra=None):
    if math.isnan(value) or math.isinf(value):
        return None
    labels = {"__name__": name, "host": host, "source": source}
    if extra:
        labels.update(extra)
    return {"labels": labels, "samples": [{"t": timestamp_ms, "v": float(value)}]}


def collect(prev, host, source):
    now_mono = time.monotonic()
    ts_ms = int(time.time() * 1000)
    metrics = []

    def add(name, value, extra=None):
        m = make_metric(name, value, ts_ms, host, source, extra)
        if m is not None:
            metrics.append(m)

    cpu = read_cpu()
    mem = read_memory()
    disk_space = read_disk_space()
    disk_io = read_disk_io()
    net = read_network()

    if mem is not None:
        total, used, pct = mem
        add("pc_memory_total_bytes", total)
        add("pc_memory_used_bytes", used)
        add("pc_memory_usage_percent", pct)

    for mount, total, used, pct in disk_space:
        labels = {"volume": mount}
        add("pc_disk_total_bytes", total, labels)
        add("pc_disk_used_bytes", used, labels)
        add("pc_disk_usage_percent", pct, labels)

    if prev is not None:
        dt = now_mono - prev["mono"]
        if dt > 0.0:
            if cpu is not None and prev["cpu"] is not None:
                d_idle = cpu[0] - prev["cpu"][0]
                d_total = cpu[1] - prev["cpu"][1]
                if d_total > 0:
                    add(
                        "pc_cpu_usage_percent",
                        max(0.0, min(100.0, 100.0 * (1.0 - d_idle / d_total))),
                    )

            for dev, (r_bytes, w_bytes) in disk_io.items():
                if dev in prev["disk_io"]:
                    pr, pw = prev["disk_io"][dev]
                    labels = {"volume": dev}
                    add(
                        "pc_disk_read_bytes_per_second",
                        max(0, r_bytes - pr) / dt,
                        labels,
                    )
                    add(
                        "pc_disk_write_bytes_per_second",
                        max(0, w_bytes - pw) / dt,
                        labels,
                    )

            for iface, (rx, tx) in net.items():
                if iface in prev["net"]:
                    prx, ptx = prev["net"][iface]
                    labels = {"interface": iface}
                    add(
                        "pc_network_receive_bytes_per_second",
                        max(0, rx - prx) / dt,
                        labels,
                    )
                    add(
                        "pc_network_send_bytes_per_second",
                        max(0, tx - ptx) / dt,
                        labels,
                    )

    snapshot = {"mono": now_mono, "cpu": cpu, "disk_io": disk_io, "net": net}
    return metrics, snapshot


def main():
    parser = argparse.ArgumentParser(
        description="Push Linux host metrics to rust-tsdb."
    )
    parser.add_argument("--endpoint", default="http://127.0.0.1:8080")
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--host", default=socket.gethostname())
    parser.add_argument("--source", default="linux")
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    url = args.endpoint.rstrip("/") + "/debug/write_json"
    if not args.dry_run:
        print(
            f"Sending Linux telemetry ({args.host}, source={args.source}) to {url} every {args.interval}s. Ctrl+C to stop."
        )

    _, prev = collect(None, args.host, args.source)
    time.sleep(min(args.interval, 0.5) if args.once else args.interval)

    while True:
        started = time.monotonic()
        metrics, prev = collect(prev, args.host, args.source)
        payload = json.dumps(metrics, separators=(",", ":")).encode("utf-8")

        if args.dry_run:
            print(payload.decode("utf-8"))
        else:
            req = urllib.request.Request(
                url,
                data=payload,
                headers={"Content-Type": "application/json; charset=utf-8"},
                method="POST",
            )
            try:
                with urllib.request.urlopen(req, timeout=10):
                    print(f"{time.strftime('%H:%M:%S')} sent {len(metrics)} series")
            except urllib.error.URLError as err:
                print(f"Write failed; retrying next interval: {err}", file=sys.stderr)

        if args.once:
            break
        remaining = args.interval - (time.monotonic() - started)
        if remaining > 0:
            time.sleep(remaining)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
