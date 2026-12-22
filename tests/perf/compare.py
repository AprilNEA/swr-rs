#!/usr/bin/env python3
"""Pair the checkout with the release baseline, or replay the historical pair."""

import argparse
import csv
import hashlib
import json
import platform
import subprocess
import tomllib
from datetime import UTC, datetime
from pathlib import Path
from statistics import median, quantiles

ROOT = Path(__file__).resolve().parent
REPO = ROOT.parents[1]
WARMUPS = 2
CASES = {
    "hot_peek": 100_000,
    "hot_cache_only": 10_000,
    "multi_key_write_peek_pair": 5_000,
    "multi_key_cache_only_1000keys": 5_000,
    "concurrent_cache_only_8readers": 8_000,
    "same_key_miss_64waiters": 64,
    "subscription_mount_snapshot_drop": 5_000,
}


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def build(role):
    """Inspect what Cargo actually compiled, not just the requested versions."""
    name = f"swr-{role}"
    result = subprocess.check_output(
        [
            "cargo",
            "build",
            "--locked",
            "--release",
            "-p",
            name,
            "--message-format=json-render-diagnostics",
        ],
        cwd=ROOT,
        text=True,
        timeout=900,
    )
    deps = set()
    cores = set()
    binary = None
    for item in map(json.loads, result.splitlines()):
        if item["reason"] != "compiler-artifact":
            continue
        target = item["target"]
        if target["name"] == name:
            if Path(target["src_path"]).resolve() != ROOT / "src/main.rs":
                raise ValueError(f"{name} no longer uses the shared workload")
            binary = Path(item["executable"])
        elif target["name"] == "swr_core":
            identifier = item["package_id"]
            if role == "candidate":
                if (
                    Path(item["manifest_path"]).resolve()
                    != REPO / "crates/swr-core/Cargo.toml"
                ):
                    raise ValueError(f"Expected checkout, got {identifier}")
                identifier = "checkout#" + identifier.split("#")[-1]
            else:
                manifest = tomllib.loads((ROOT / role / "Cargo.toml").read_text())
                version = manifest["dependencies"]["swr-core"].removeprefix("=")
                if not identifier.startswith("registry+") or not identifier.endswith(
                    f"#swr-core@{version}"
                ):
                    raise ValueError(f"Unexpected {role} source: {identifier}")
            cores.add(identifier)
        else:
            deps.add((item["package_id"], tuple(sorted(item["features"]))))
    if not binary or not binary.is_file() or len(cores) != 1 or not deps:
        raise ValueError(f"Incomplete build for {name}")
    return binary, cores.pop(), deps


def parse(text):
    rows = list(csv.DictReader(text.splitlines()))
    if len(rows) != len(CASES) or {r["case"] for r in rows} != CASES.keys():
        raise ValueError("Expected every benchmark exactly once")
    values = {}
    for row in rows:
        key = row["case"]
        elapsed = int(row["elapsed_ns"])
        if elapsed <= 0 or int(row["operations"]) != CASES[key]:
            raise ValueError(f"Invalid workload for {key}: {row}")
        values[key] = elapsed
    return values


def summarize(samples):
    for case, count in CASES.items():
        before, after = zip(*[(a[case] / count, b[case] / count) for a, b in samples])
        changes = [100 * (b / a - 1) for a, b in zip(before, after)]
        q1, _, q3 = quantiles(changes, n=4)
        yield [
            case,
            len(samples),
            *[
                round(x, 3)
                for x in (median(before), median(after), median(changes), q1, q3)
            ],
        ]


def compare(roles, pairs, out):
    first, second = roles
    builds = {role: build(role) for role in roles}
    diff = builds[first][2] ^ builds[second][2]
    if diff:
        raise ValueError(f"Non-core dependencies or features differ: {sorted(diff)}")
    out.mkdir(parents=True, exist_ok=True)
    metadata = {
        "utc": datetime.now(UTC).isoformat(),
        "rustc": subprocess.check_output(["rustc", "-Vv"], cwd=ROOT, text=True).strip(),
        "cargo": subprocess.check_output(["cargo", "-V"], cwd=ROOT, text=True).strip(),
        "platform": platform.platform(),
        "profile": "release",
        "workload_sha256": digest(ROOT / "src/main.rs"),
        "lock_sha256": digest(ROOT / "Cargo.lock"),
        "dependencies": sorted(builds[first][2]),
        "roles": roles,
        "cores": {r: builds[r][1] for r in roles},
        "executables_sha256": {r: digest(builds[r][0]) for r in roles},
        "warmup_pairs": WARMUPS,
        "measured_pairs": pairs,
    }
    if (REPO / ".git").exists():
        metadata["head"] = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=REPO, text=True
        ).strip()
        metadata["dirty"] = bool(
            subprocess.check_output(["git", "status", "--porcelain"], cwd=REPO)
        )
    (out / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    samples = []
    with (out / "raw.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            ["pair", "warmup", "order", "build", "case", "operations", "elapsed_ns"]
        )
        for index in range(WARMUPS + pairs):
            warmup = index < WARMUPS
            sample = {}
            for pos, role in enumerate(roles if index % 2 == 0 else roles[::-1]):
                text = subprocess.check_output(
                    [builds[role][0]], cwd=ROOT, text=True, timeout=180
                )
                sample[role] = parse(text)
                for case, elapsed in sample[role].items():
                    writer.writerow(
                        [index, warmup, pos, role, case, CASES[case], elapsed]
                    )
            f.flush()
            if not warmup:
                samples.append((sample[first], sample[second]))
            if len(samples) and len(samples) % 20 == 0:
                print(f"{len(samples)}/{pairs} measured pairs", flush=True)
    with (out / "summary.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "case",
                "pairs",
                f"{first}_ns",
                f"{second}_ns",
                "paired_pct",
                "q1_pct",
                "q3_pct",
            ]
        )
        writer.writerows(summarize(samples))
    print((out / "summary.csv").read_text())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--historical", action="store_true", help="compare the two registry releases"
    )
    parser.add_argument("--pairs", type=int, default=100)
    parser.add_argument(
        "--out",
        type=Path,
        help="output directory (default: tests/perf/target/results/<pair>)",
    )
    args = parser.parse_args()
    if not 4 <= args.pairs <= 1000:
        parser.error("--pairs must be between 4 and 1000")
    pair = ("legacy", "baseline") if args.historical else ("baseline", "candidate")
    compare(pair, args.pairs, args.out or ROOT / "target/results" / "-".join(pair))
