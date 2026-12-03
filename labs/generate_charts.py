"""Generate PNG charts from raw benchmark and lab JSON outputs."""

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

RAW_DIR = Path("results/raw")
CHART_DIR = Path("results/charts")


def plot_variants() -> None:
    p = RAW_DIR / "variant_benchmarks.json"
    if not p.exists():
        return
    data = json.loads(p.read_text())
    variants = list(data["variants"].keys())
    labels = ["Baseline", "+Redis\nCache", "+Single-\nFlight", "+Hedged\nReads", "All On\n(+Breaker)"]
    p50 = [data["variants"][v]["median"]["p50_ms"] for v in variants]
    p95 = [data["variants"][v]["median"]["p95_ms"] for v in variants]
    p99 = [data["variants"][v]["median"]["p99_ms"] for v in variants]
    tput = [data["variants"][v]["median"]["throughput_rps"] for v in variants]

    x = np.arange(len(variants))
    w = 0.25
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5))

    ax1.bar(x - w, p50, w, label="p50 (ms)", color="#2563eb")
    ax1.bar(x, p95, w, label="p95 (ms)", color="#f59e0b")
    ax1.bar(x + w, p99, w, label="p99 (ms)", color="#dc2626")
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels)
    ax1.set_ylabel("Latency (ms)")
    ax1.set_title(f"Open-Loop Latency by Variant (@ {data['rps']} RPS, median of {data['runs']} runs)")
    ax1.legend()
    ax1.grid(axis="y", alpha=0.3)

    ax2.bar(x, tput, 0.5, color="#10b981")
    ax2.set_xticks(x)
    ax2.set_xticklabels(labels)
    ax2.set_ylabel("Throughput (req/s)")
    ax2.set_title("Achieved Throughput by Variant")
    ax2.grid(axis="y", alpha=0.3)

    plt.tight_layout()
    plt.savefig(CHART_DIR / "variant_latency_throughput.png", dpi=160)
    plt.close()


def plot_chaos() -> None:
    p = RAW_DIR / "chaos_drills.json"
    if not p.exists():
        return
    data = json.loads(p.read_text())
    drills = list(data["drills"].keys())
    labels = ["Kill\nPrimary", "Partition\nNode", "Slow Node\n(220ms)", "Kill Kafka\nConsumer"]

    p99_off = [data["drills"][d]["resilience_off"]["median"]["p99_during_event_ms"] for d in drills]
    p99_on = [data["drills"][d]["resilience_on"]["median"]["p99_during_event_ms"] for d in drills]
    err_off = [data["drills"][d]["resilience_off"]["median"]["peak_1s_error_spike_pct"] for d in drills]
    err_on = [data["drills"][d]["resilience_on"]["median"]["peak_1s_error_spike_pct"] for d in drills]

    x = np.arange(len(drills))
    w = 0.35
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5))

    ax1.bar(x - w / 2, p99_off, w, label="Resilience OFF", color="#ef4444")
    ax1.bar(x + w / 2, p99_on, w, label="Resilience ON", color="#10b981")
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels)
    ax1.set_ylabel("p99 During Event (ms)")
    ax1.set_title("Chaos Drills: p99 Latency During Fault")
    ax1.legend()
    ax1.grid(axis="y", alpha=0.3)

    ax2.bar(x - w / 2, err_off, w, label="Resilience OFF", color="#ef4444")
    ax2.bar(x + w / 2, err_on, w, label="Resilience ON", color="#10b981")
    ax2.set_xticks(x)
    ax2.set_xticklabels(labels)
    ax2.set_ylabel("Peak 1s Error Spike (%)")
    ax2.set_title("Chaos Drills: Peak Error Spike")
    ax2.legend()
    ax2.grid(axis="y", alpha=0.3)

    plt.tight_layout()
    plt.savefig(CHART_DIR / "chaos_drills.png", dpi=160)
    plt.close()


def plot_durability() -> None:
    p = RAW_DIR / "durability_lab.json"
    if not p.exists():
        return
    data = json.loads(p.read_text())
    sc = data["scenarios"]
    names = ["Step-Down\nw:1", "Step-Down\nw:majority", "Partition\nw:1", "Partition\nw:majority"]
    keys = ["stepdown_w1", "stepdown_w_majority", "partition_w1", "partition_w_majority"]
    lost = [sc[k]["median"]["acknowledged_but_lost"] for k in keys]
    lat = [sc[k]["median"]["write_p95_ms"] for k in keys]

    x = np.arange(len(keys))
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.5))
    ax1.bar(x, lost, 0.5, color=["#f59e0b", "#10b981", "#dc2626", "#10b981"])
    ax1.set_xticks(x)
    ax1.set_xticklabels(names)
    ax1.set_ylabel("Acknowledged-but-Lost Writes")
    ax1.set_title("Durability Lab: Data Loss Under Faults")
    ax1.grid(axis="y", alpha=0.3)

    ax2.bar(x, lat, 0.5, color="#3b82f6")
    ax2.set_xticks(x)
    ax2.set_xticklabels(names)
    ax2.set_ylabel("Write p95 Latency (ms)")
    ax2.set_title("Durability Lab: Write Latency Cost")
    ax2.grid(axis="y", alpha=0.3)

    plt.tight_layout()
    plt.savefig(CHART_DIR / "durability_lab.png", dpi=160)
    plt.close()


def plot_index_lab() -> None:
    p = RAW_DIR / "index_schema_lab.json"
    if not p.exists():
        return
    data = json.loads(p.read_text())
    pats = list(data["patterns"].keys())
    short = ["Q1 ESR\nCompound", "Q2 Agent+\nTopic", "Q3 Session\nReplay", "Q4 Tags\nMultikey", "Q5 TTL\nWorking"]
    before_ms = [max(0.1, data["patterns"][k]["before"]["execTimeMs"]) for k in pats]
    after_ms = [max(0.1, data["patterns"][k]["after"]["execTimeMs"]) for k in pats]

    x = np.arange(len(pats))
    w = 0.35
    fig, ax = plt.subplots(figsize=(10, 5))
    ax.bar(x - w / 2, before_ms, w, label="Before Indexing (COLLSCAN)", color="#ef4444")
    ax.bar(x + w / 2, after_ms, w, label="After Indexing (IXSCAN)", color="#10b981")
    ax.set_yscale("log")
    ax.set_xticks(x)
    ax.set_xticklabels(short)
    ax.set_ylabel("Execution Time (ms, log scale)")
    ax.set_title(f"Index Lab on {data['load_info']['documents']:,} Documents: explain('executionStats')")
    ax.legend()
    ax.grid(axis="y", alpha=0.3)

    plt.tight_layout()
    plt.savefig(CHART_DIR / "index_lab_before_after.png", dpi=160)
    plt.close()


def main() -> None:
    CHART_DIR.mkdir(parents=True, exist_ok=True)
    plot_variants()
    plot_chaos()
    plot_durability()
    plot_index_lab()
    print(f"Generated charts in {CHART_DIR.resolve()}")


if __name__ == "__main__":
    main()
