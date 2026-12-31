#!/usr/bin/env python3
"""Run rust-tsdb benchmarks with optional perf and heaptrack profiling.

Saves raw perf/heaptrack captures alongside plain-text reports ready to paste
or diff across configurations. Never launches heaptrack_gui.
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path


@dataclasses.dataclass(frozen=True)
class BenchCase:
    name: str
    module: str
    rust_test: str
    memory_target: str | None


MODULES: dict[str, tuple[str, list[tuple[str, str | None]]]] = {
    "flush_query": (
        "engine_benchmarks::flush_query::bench_flush_and_query",
        [
            ("db_flush", "flush_query"),
            ("db_query_mem", "flush_query"),
            ("db_query_disk", "flush_query"),
            ("db_query_mixed", "flush_query"),
        ],
    ),
    "http": (
        "engine_benchmarks::http::bench_http",
        [
            ("http_remote_write", "http"),
            ("http_query_instant", "http"),
            ("http_query_range", "http"),
            ("http_query_window", "http"),
        ],
    ),
    "wal": (
        "engine_benchmarks::wal::bench_wal",
        [
            ("wal_append_1w", None),
            ("wal_append_8w", None),
            ("wal_written_latency_1t", None),
            ("wal_written_latency_8t", None),
            ("wal_replay", None),
        ],
    ),
    "write": (
        "engine_benchmarks::write::bench_db_write",
        [
            ("db_write_hot_1w", "db_write_hot"),
            ("db_write_hot_8w", "db_write_hot"),
            ("db_write_cold_1w", "db_write_cold"),
            ("db_write_cold_8w", "db_write_cold"),
            ("db_write_hot_latency", "db_write_hot"),
        ],
    ),
}

ALL_MEMORY_TARGETS = [
    "db_footprint",
    "db_write_hot",
    "db_write_cold",
    "flush_query",
    "http",
]

ALLOCATOR_FEATURES = {"mimalloc", "jemalloc", "snmalloc"}


def all_cases() -> list[BenchCase]:
    cases: list[BenchCase] = []
    for mod, (rust_test, entries) in MODULES.items():
        for name, mem_target in entries:
            cases.append(
                BenchCase(
                    name=name, module=mod, rust_test=rust_test, memory_target=mem_target
                )
            )
    return cases


def split_csv_args(values: list[str] | None) -> list[str]:
    if not values:
        return []
    out: list[str] = []
    for item in values:
        for part in item.split(","):
            part = part.strip()
            if part:
                out.append(part)
    return out


def find_repo_root() -> Path:
    for start in (Path.cwd(), Path(__file__).resolve().parent):
        for candidate in (start, *start.parents):
            if (candidate / "Cargo.toml").is_file() and (
                candidate / "tests" / "bench_engine.rs"
            ).is_file():
                return candidate
    raise SystemExit(
        "error: could not locate rust-tsdb repo root (Cargo.toml + tests/bench_engine.rs)"
    )


def sanitize_name(name: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", name.strip())
    if not cleaned or cleaned in {".", ".."}:
        raise SystemExit(f"error: invalid run name: {name!r}")
    return cleaned


def run_cmd(
    cmd: list[str],
    *,
    cwd: Path,
    env: dict[str, str] | None = None,
    capture_stdout: bool = False,
    dry_run: bool = False,
) -> subprocess.CompletedProcess[str]:
    print(f"  $ {' '.join(cmd)}", flush=True)
    if dry_run:
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
    return subprocess.run(
        cmd,
        cwd=cwd,
        env=env,
        text=True,
        stdout=subprocess.PIPE if capture_stdout else None,
        check=True,
    )


def git_info(repo_root: Path) -> dict[str, str]:
    def _git(*args: str) -> str:
        res = subprocess.run(
            ["git", *args],
            cwd=repo_root,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        )
        return res.stdout.strip() if res.returncode == 0 else "unknown"

    dirty = "dirty" if _git("status", "--porcelain") else "clean"
    rustc = subprocess.run(
        ["rustc", "--version"],
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    )
    return {
        "branch": _git("rev-parse", "--abbrev-ref", "HEAD"),
        "commit": _git("rev-parse", "--short", "HEAD"),
        "worktree": dirty,
        "rustc": rustc.stdout.strip() if rustc.returncode == 0 else "unknown",
    }


def check_perf_permissions() -> None:
    paranoid_path = Path("/proc/sys/kernel/perf_event_paranoid")
    if not paranoid_path.is_file():
        return
    try:
        val = int(paranoid_path.read_text().strip())
    except ValueError:
        return
    if val > 1:
        raise SystemExit(
            f"error: /proc/sys/kernel/perf_event_paranoid is {val} (must be <= 1 for perf).\n"
            "Fix with: echo '1' | sudo tee /proc/sys/kernel/perf_event_paranoid\n"
            "Or pass --no-perf to skip CPU profiling."
        )


def build_test_binary(
    repo_root: Path,
    target: str,
    profile: str,
    features: list[str],
    dry_run: bool,
) -> Path:
    cmd = [
        "cargo",
        "test",
        "--profile",
        profile,
        "--test",
        target,
        "--no-run",
        "--message-format=json",
    ]
    if features:
        cmd.extend(["--features", ",".join(features)])

    # Always enable frame pointers so bench_engine and bench_engine_memory share
    # identical RUSTFLAGS and keep Cargo's incremental build cache warm.
    env = os.environ.copy()
    existing = env.get("RUSTFLAGS", "").strip()
    flag = "-C force-frame-pointers=yes"
    if flag not in existing:
        env["RUSTFLAGS"] = f"{existing} {flag}".strip()

    print(
        f"\n==> Building {target} (profile={profile}, features={features or ['default']})",
        flush=True,
    )
    res = run_cmd(cmd, cwd=repo_root, env=env, capture_stdout=True, dry_run=dry_run)
    if dry_run:
        return repo_root / "target" / profile / f"{target}-DRYRUN"

    executable: Path | None = None
    for line in res.stdout.splitlines():
        if not line.startswith("{"):
            continue
        msg = json.loads(line)
        if (
            msg.get("reason") == "compiler-artifact"
            and msg.get("target", {}).get("name") == target
            and msg.get("executable")
        ):
            executable = Path(msg["executable"])

    if executable is None or not executable.is_file():
        raise SystemExit(
            f"error: could not find built test binary for target {target!r}"
        )
    print(f"  binary: {executable}", flush=True)
    return executable


def select_targets(
    requested_modules: list[str],
    requested_tests: list[str],
) -> tuple[list[BenchCase], list[str]]:
    if requested_modules:
        unknown = [m for m in requested_modules if m not in MODULES]
        if unknown:
            raise SystemExit(
                f"error: unknown module(s): {', '.join(unknown)}. Valid: {', '.join(MODULES)}"
            )
        pool = [c for c in all_cases() if c.module in requested_modules]
    else:
        pool = all_cases()

    selected_cases: list[BenchCase] = []
    mem_targets: list[str] = []

    if requested_tests:
        for case in pool:
            if any(pat in case.name for pat in requested_tests):
                selected_cases.append(case)
        for mt in ALL_MEMORY_TARGETS:
            if any(pat in mt for pat in requested_tests) and mt not in mem_targets:
                mem_targets.append(mt)
    else:
        selected_cases = pool
        if not requested_modules or "write" in requested_modules:
            mem_targets.append("db_footprint")

    for case in selected_cases:
        if case.memory_target and case.memory_target not in mem_targets:
            mem_targets.append(case.memory_target)

    if not selected_cases and not mem_targets:
        raise SystemExit(
            "error: filters matched 0 benchmarks. Run with --list to see valid modules and tests."
        )

    return selected_cases, mem_targets


def bench_env(bench_filter: str, bench_dir: Path | None) -> dict[str, str]:
    env = os.environ.copy()
    env["TSDB_BENCH_FILTER"] = bench_filter
    if bench_dir is not None:
        env["TSDB_BENCH_DIR"] = str(bench_dir)
    return env


def test_binary_cmd(binary: Path, rust_test: str) -> list[str]:
    return [
        str(binary),
        "--exact",
        rust_test,
        "--ignored",
        "--nocapture",
        "--test-threads=1",
    ]


def find_heaptrack_output(prefix: Path) -> Path:
    for ext in (".zst", ".gz", ""):
        candidate = Path(f"{prefix}{ext}")
        if candidate.is_file():
            return candidate
    matches = sorted(prefix.parent.glob(f"{prefix.name}.*"))
    if matches:
        return matches[0]
    raise SystemExit(
        f"error: heaptrack did not produce an output file for prefix {prefix}"
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run rust-tsdb benchmarks and save perf + heaptrack raw and .txt reports.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "run_name",
        nargs="?",
        help="Name for this run/configuration (e.g. baseline, streaming-json, arc-labels).",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        help="List all benchmark modules, test cases, and memory targets, then exit.",
    )
    parser.add_argument(
        "-m",
        "--modules",
        nargs="+",
        help=f"Filter by benchmark module(s): {', '.join(MODULES)} (space or comma separated).",
    )
    parser.add_argument(
        "-t",
        "--tests",
        nargs="+",
        help="Filter by test name or substring (e.g. http_query_range db_query_disk db_write_cold_8w).",
    )
    parser.add_argument(
        "-o",
        "--output-dir",
        type=Path,
        default=Path("target/bench-runs"),
        help="Base output directory; results are saved under <output-dir>/<run_name>/.",
    )
    parser.add_argument(
        "--timestamp",
        action="store_true",
        help="Append -YYYYMMDD-HHMMSS to the run directory name.",
    )
    parser.add_argument(
        "--profile",
        default="profiling",
        help="Cargo build profile.",
    )
    parser.add_argument(
        "--features",
        nargs="+",
        help="Cargo features for bench_engine (e.g. mimalloc, jemalloc, snmalloc).",
    )
    parser.add_argument(
        "--bench-dir",
        type=Path,
        default=None,
        help="Override TSDB_BENCH_DIR (defaults to repo's target/bench-tmp).",
    )
    parser.add_argument(
        "--bench-only",
        action="store_true",
        help="Run only uninstrumented bench_engine + bench_engine_memory (skip perf & heaptrack).",
    )
    parser.add_argument(
        "--no-bench", action="store_true", help="Skip uninstrumented bench_engine run."
    )
    parser.add_argument(
        "--no-memory", action="store_true", help="Skip bench_engine_memory run."
    )
    parser.add_argument(
        "--no-perf", action="store_true", help="Skip perf CPU profiling."
    )
    parser.add_argument(
        "--no-heaptrack",
        action="store_true",
        help="Skip heaptrack allocation profiling.",
    )
    parser.add_argument(
        "--force-heaptrack",
        action="store_true",
        help="Run heaptrack even when a custom allocator Cargo feature is enabled.",
    )
    parser.add_argument(
        "--perf-freq", type=int, default=999, help="perf sampling frequency (Hz)."
    )
    parser.add_argument(
        "--ht-peaks",
        type=int,
        default=15,
        help="Number of hotspots (-n) to export with heaptrack_print.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print planned commands without executing.",
    )
    return parser.parse_args()


def print_catalog() -> None:
    print("Benchmark modules & cases (bench_engine):")
    for mod, (rust_test, entries) in MODULES.items():
        print(f"  {mod} ({rust_test}):")
        for name, mem in entries:
            suffix = f"  [mem: {mem}]" if mem else ""
            print(f"    - {name}{suffix}")
    print("\nMemory targets (bench_engine_memory):")
    for mt in ALL_MEMORY_TARGETS:
        print(f"  - {mt}")


def main() -> None:
    args = parse_args()
    if args.list:
        print_catalog()
        return

    if not args.run_name:
        raise SystemExit("error: run_name is required (or pass --list)")

    repo_root = find_repo_root()
    requested_modules = split_csv_args(args.modules)
    requested_tests = split_csv_args(args.tests)
    features = split_csv_args(args.features)

    selected_cases, mem_targets = select_targets(requested_modules, requested_tests)

    run_perf = (not args.no_perf) and (not args.bench_only) and bool(selected_cases)
    run_heaptrack = (
        (not args.no_heaptrack) and (not args.bench_only) and bool(selected_cases)
    )
    run_bench = (not args.no_bench) and bool(selected_cases)
    run_memory = (not args.no_memory) and bool(mem_targets)

    custom_allocs = ALLOCATOR_FEATURES.intersection(features)
    if run_heaptrack and custom_allocs and not args.force_heaptrack:
        print(
            f"warning: skipping heaptrack because custom allocator feature(s) {sorted(custom_allocs)} "
            "bypass glibc LD_PRELOAD hooks (pass --force-heaptrack to override).",
            file=sys.stderr,
        )
        run_heaptrack = False

    if not args.dry_run:
        if run_perf:
            if shutil.which("perf") is None:
                raise SystemExit("error: 'perf' not found in PATH (or pass --no-perf)")
            check_perf_permissions()
        if run_heaptrack:
            for tool in ("heaptrack", "heaptrack_print"):
                if shutil.which(tool) is None:
                    raise SystemExit(
                        f"error: '{tool}' not found in PATH (or pass --no-heaptrack)"
                    )

    run_slug = sanitize_name(args.run_name)
    if args.timestamp:
        run_slug = f"{run_slug}-{dt.datetime.now().strftime('%Y%m%d-%H%M%S')}"

    base_out = (
        args.output_dir
        if args.output_dir.is_absolute()
        else (repo_root / args.output_dir)
    )
    run_dir = base_out / run_slug
    perf_dir = run_dir / "perf"
    ht_dir = run_dir / "heaptrack"

    if not args.dry_run:
        run_dir.mkdir(parents=True, exist_ok=True)
        if run_perf:
            perf_dir.mkdir(parents=True, exist_ok=True)
        if run_heaptrack:
            ht_dir.mkdir(parents=True, exist_ok=True)

    print(f"Run name:       {args.run_name}")
    print(f"Output dir:     {run_dir}")
    print(f"Engine cases:   {[c.name for c in selected_cases]}")
    print(f"Memory targets: {mem_targets if run_memory else []}")
    print(
        f"Stages:         bench={run_bench}, memory={run_memory}, "
        f"perf={run_perf}, heaptrack={run_heaptrack}"
    )

    engine_bin: Path | None = None
    if run_bench or run_perf or run_heaptrack:
        engine_bin = build_test_binary(
            repo_root,
            target="bench_engine",
            profile=args.profile,
            features=features,
            dry_run=args.dry_run,
        )

    memory_bin: Path | None = None
    if run_memory:
        if features:
            print(
                "note: building bench_engine_memory without --features "
                "(uses TrackingAllocator over System).",
                flush=True,
            )
        memory_bin = build_test_binary(
            repo_root,
            target="bench_engine_memory",
            profile=args.profile,
            features=[],
            dry_run=args.dry_run,
        )

    bench_lines: list[str] = []
    bench_raw_chunks: list[str] = []
    mem_lines: list[str] = []
    mem_raw_chunks: list[str] = []
    generated_txts: list[Path] = []

    # 1. Clean uninstrumented bench_engine run
    if run_bench and engine_bin is not None:
        print("\n==> Running uninstrumented bench_engine", flush=True)
        for case in selected_cases:
            res = run_cmd(
                test_binary_cmd(engine_bin, case.rust_test),
                cwd=repo_root,
                env=bench_env(case.name, args.bench_dir),
                capture_stdout=True,
                dry_run=args.dry_run,
            )
            if not args.dry_run:
                bench_raw_chunks.append(
                    f"### {case.name} ({case.rust_test})\n{res.stdout}\n"
                )
                matched = []
                for ln in res.stdout.splitlines():
                    idx = ln.find("bench=")
                    if idx != -1:
                        matched.append(ln[idx:])
                if not matched:
                    print(
                        f"  WARNING: no 'bench=' output emitted for {case.name}!",
                        file=sys.stderr,
                    )
                for ln in matched:
                    print(f"  {ln}", flush=True)
                    bench_lines.append(ln)

        if not args.dry_run:
            out_path = run_dir / "bench_engine.txt"
            out_path.write_text("".join(bench_raw_chunks))
            generated_txts.append(out_path)

    # 2. Memory & allocation-churn benchmark
    if run_memory and memory_bin is not None:
        print("\n==> Running bench_engine_memory", flush=True)
        for mt in mem_targets:
            res = run_cmd(
                test_binary_cmd(memory_bin, "memory::bench_engine_memory"),
                cwd=repo_root,
                env=bench_env(mt, args.bench_dir),
                capture_stdout=True,
                dry_run=args.dry_run,
            )
            for ln in res.stdout.splitlines():
                for prefix in ("mem ", "alloc "):
                    idx = ln.find(prefix)
                    if idx != -1:
                        clean = ln[idx:]
                        print(f"  {clean}", flush=True)
                        mem_lines.append(clean)
                        break
            if not args.dry_run:
                mem_raw_chunks.append(f"### {mt}\n{res.stdout}\n")
                for ln in res.stdout.splitlines():
                    for prefix in ("mem", "alloc "):
                        idx = ln.find(prefix)
                        if idx != -1:
                            clean = ln[idx:]
                            print(f" {clean}", flush=True)
                            mem_lines.append(clean)
                            break

        if not args.dry_run:
            out_path = run_dir / "bench_memory.txt"
            out_path.write_text("".join(mem_raw_chunks))
            generated_txts.append(out_path)

    # 3. CPU profiling with perf
    if run_perf and engine_bin is not None:
        print("\n==> Recording perf CPU profiles", flush=True)
        for case in selected_cases:
            perf_data = perf_dir / f"perf_{case.name}.data"
            self_txt = perf_dir / f"cpu_self_{case.name}.txt"
            tree_txt = perf_dir / f"cpu_tree_{case.name}.txt"

            print(f"\n--- perf: {case.name} ---", flush=True)
            rec_cmd = [
                "perf",
                "record",
                "-F",
                str(args.perf_freq),
                "-g",
                "--call-graph",
                "fp",
                "-o",
                str(perf_data),
                "--",
                *test_binary_cmd(engine_bin, case.rust_test),
            ]
            rec_res = run_cmd(
                rec_cmd,
                cwd=repo_root,
                env=bench_env(case.name, args.bench_dir),
                capture_stdout=True,
                dry_run=args.dry_run,
            )
            if not args.dry_run and f"bench={case.name}" not in rec_res.stdout:
                print(
                    f"  WARNING: perf run for {case.name} did not print 'bench={case.name}'!",
                    file=sys.stderr,
                )

            self_res = run_cmd(
                [
                    "perf",
                    "report",
                    "-i",
                    str(perf_data),
                    "--stdio",
                    "--no-children",
                    "--percent-limit",
                    "0.5",
                    "--sort",
                    "comm,dso,symbol",
                ],
                cwd=repo_root,
                capture_stdout=True,
                dry_run=args.dry_run,
            )
            tree_res = run_cmd(
                [
                    "perf",
                    "report",
                    "-i",
                    str(perf_data),
                    "--stdio",
                    "--children",
                    "--percent-limit",
                    "1.0",
                    "--max-stack",
                    "12",
                    "-g",
                    "graph,1.0,caller",
                    "--sort",
                    "comm,symbol",
                ],
                cwd=repo_root,
                capture_stdout=True,
                dry_run=args.dry_run,
            )
            if not args.dry_run:
                self_txt.write_text(self_res.stdout)
                tree_txt.write_text(tree_res.stdout)
                generated_txts.extend([self_txt, tree_txt])

    # 4. Allocation profiling with heaptrack (CLI only; heaptrack_gui is never invoked)
    if run_heaptrack and engine_bin is not None:
        print(
            "\n==> Recording heaptrack allocation profiles (GUI disabled)", flush=True
        )
        for case in selected_cases:
            ht_prefix = ht_dir / f"ht_{case.name}"
            ht_txt = ht_dir / f"ht_{case.name}.txt"

            print(f"\n--- heaptrack: {case.name} ---", flush=True)
            if not args.dry_run:
                for stale in ht_dir.glob(f"ht_{case.name}.*"):
                    if stale.suffix in {".zst", ".gz"}:
                        stale.unlink()

            ht_cmd = [
                "heaptrack",
                "--record-only",
                "-o",
                str(ht_prefix),
                "--",
                *test_binary_cmd(engine_bin, case.rust_test),
            ]
            ht_res = run_cmd(
                ht_cmd,
                cwd=repo_root,
                env=bench_env(case.name, args.bench_dir),
                capture_stdout=True,
                dry_run=args.dry_run,
            )
            if not args.dry_run and f"bench={case.name}" not in ht_res.stdout:
                print(
                    f"  WARNING: heaptrack run for {case.name} did not print 'bench={case.name}'!",
                    file=sys.stderr,
                )

            if args.dry_run:
                run_cmd(
                    [
                        "heaptrack_print",
                        "-a",
                        "1",
                        "-T",
                        "1",
                        "-p",
                        "1",
                        "-n",
                        str(args.ht_peaks),
                        f"{ht_prefix}.zst",
                    ],
                    cwd=repo_root,
                    capture_stdout=True,
                    dry_run=True,
                )
            else:
                ht_archive = find_heaptrack_output(ht_prefix)
                print_res = run_cmd(
                    [
                        "heaptrack_print",
                        "-a",
                        "1",
                        "-T",
                        "1",
                        "-p",
                        "1",
                        "-n",
                        str(args.ht_peaks),
                        str(ht_archive),
                    ],
                    cwd=repo_root,
                    capture_stdout=True,
                    dry_run=False,
                )
                ht_txt.write_text(print_res.stdout)
                generated_txts.append(ht_txt)

    # 5. Write paste-ready summary.txt
    if not args.dry_run:
        meta = git_info(repo_root)
        summary_lines = [
            f"run_name:       {args.run_name}",
            f"timestamp:      {dt.datetime.now().isoformat(timespec='seconds')}",
            f"git:            {meta['branch']}@{meta['commit']} ({meta['worktree']})",
            f"rustc:          {meta['rustc']}",
            f"profile:        {args.profile}",
            f"features:       {','.join(features) if features else 'default (glibc)'}",
            f"modules:        {','.join(requested_modules) if requested_modules else 'all'}",
            f"tests_filter:   {','.join(requested_tests) if requested_tests else 'all'}",
            f"selected_cases: {','.join(c.name for c in selected_cases)}",
            "",
        ]
        if bench_lines:
            summary_lines.append("=== bench_engine ===")
            summary_lines.extend(bench_lines)
            summary_lines.append("")
        if mem_lines:
            summary_lines.append("=== bench_engine_memory ===")
            summary_lines.extend(mem_lines)
            summary_lines.append("")

        summary_path = run_dir / "summary.txt"
        summary_lines.append("=== generated_txt_files ===")
        summary_lines.extend(
            str(p.relative_to(run_dir)) for p in [summary_path, *generated_txts]
        )
        summary_path.write_text("\n".join(summary_lines) + "\n")

        print(f"\nDone! Paste-ready summary: {summary_path}")
        print(f"All artifacts saved under: {run_dir}")


if __name__ == "__main__":
    main()
