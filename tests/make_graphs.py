"""Turn the CSV files in ./results/ into PNG graphs for the report.

  pip install matplotlib        (once)
  python tests/make_graphs.py
Graphs are written to ./results/ (e.g. results/g1_throughput_vs_loss.png).
Experiments whose CSV is missing are skipped.
"""
import csv
import os
import sys
from collections import defaultdict

try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
except ImportError:
    sys.exit("matplotlib is missing. Install it with:  pip install matplotlib")

R = "results"


def read(name):
    path = os.path.join(R, name)
    if not os.path.exists(path):
        print("skip (missing):", name)
        return None
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def fnum(x):
    try:
        return float(x)
    except ValueError:
        return float("nan")


def finish(fig, ax, title, xlabel, ylabel, fname, legend=False):
    ax.set_title(title)
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    ax.grid(True, alpha=0.3)
    if legend:
        ax.legend()
    fig.tight_layout()
    fig.savefig(os.path.join(R, fname), dpi=150)
    plt.close(fig)
    print("wrote", os.path.join(R, fname))


def g1():
    rows = read("e1_reliability_vs_loss.csv")
    if not rows:
        return
    x = [fnum(r["loss_percent"]) for r in rows]
    fig, ax = plt.subplots(figsize=(6, 4))
    ax.plot(x, [fnum(r["throughput_KBps"]) for r in rows], "o-", color="tab:blue")
    ax.set_yscale("log")
    finish(fig, ax, "Reliable UDP throughput vs packet loss", "Packet loss (%) each direction",
           "Throughput (KB/s, log scale)", "g1_throughput_vs_loss.png")
    fig, ax = plt.subplots(figsize=(6, 4))
    ax.bar([str(int(v)) for v in x], [fnum(r["retransmissions"]) for r in rows], color="tab:orange")
    finish(fig, ax, "Retransmissions vs packet loss", "Packet loss (%)",
           "Retransmitted packets", "g2_retransmissions_vs_loss.png")


def g3():
    rows = read("e2_download_vs_sources.csv")
    if not rows:
        return
    groups = defaultdict(lambda: defaultdict(list))
    shares = defaultdict(list)
    for r in rows:
        loss, lim = int(fnum(r["loss_percent"])), int(fnum(r.get("upload_limit_KBps", "0") or 0))
        label = ("%d%% packet loss" % loss) if loss else "no loss"
        if lim:
            label += ", upload limited to %d KB/s per peer" % lim
        k = int(fnum(r["source_peers"]))
        groups[label][k].append(fnum(r["seconds"]))
        shares[k].append(fnum(r.get("max_share_from_one_source_percent", "nan")))
    fig, ax = plt.subplots(figsize=(7, 4.5))
    for label, d in groups.items():
        ks = sorted(d)
        ax.errorbar(ks, [sum(d[k]) / len(d[k]) for k in ks],
                    yerr=[(max(d[k]) - min(d[k])) / 2 for k in ks], marker="o", capsize=3,
                    label=label)
    ax.set_xticks(sorted({k for d in groups.values() for k in d}))
    finish(fig, ax, "Download time of a 2 MB file vs number of source peers",
           "Number of source peers (chunks fetched in parallel)", "Download time (s)",
           "g3_download_vs_sources.png", legend=True)
    ks = sorted(shares)
    fig, ax = plt.subplots(figsize=(6, 4))
    ax.plot(ks, [sum(shares[k]) / len(shares[k]) for k in ks], "o-", color="tab:green")
    ax.set_xticks(ks)
    ax.set_ylim(0, 105)
    finish(fig, ax, "Load spreading: largest share of chunks served by one peer",
           "Number of source peers", "Chunks from the busiest source (%)",
           "g3b_load_spreading.png")


def g4():
    rows = read("e3_fault_tolerance.csv")
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(6, 4))
    xs = list(range(len(rows)))
    w = 0.38
    ax.bar([i - w / 2 for i in xs], [fnum(r["baseline_seconds"]) for r in rows], w,
           label="No crash", color="tab:green")
    ax.bar([i + w / 2 for i in xs], [fnum(r["with_crash_seconds"]) for r in rows], w,
           label="Source peer crashes mid-download", color="tab:red")
    ax.set_xticks(xs)
    ax.set_xticklabels(["trial %s" % r["trial"] for r in rows])
    finish(fig, ax, "Download of a 4 MB file with and without a source crash", "",
           "Download time (s)", "g4_crash_during_download.png", legend=True)
    fig, ax = plt.subplots(figsize=(6, 4))
    ax.bar([i - w / 2 for i in xs], [fnum(r["crash_detected_after_s"]) for r in rows], w,
           label="Crash detected by all peers", color="tab:purple")
    ax.bar([i + w / 2 for i in xs], [fnum(r["two_copies_restored_after_s"]) for r in rows], w,
           label="2 copies of every chunk restored", color="tab:cyan")
    ax.set_xticks(xs)
    ax.set_xticklabels(["trial %s" % r["trial"] for r in rows])
    finish(fig, ax, "Recovery after a peer crash", "", "Time since crash (s)",
           "g5_recovery_after_crash.png", legend=True)


def g6():
    rows = read("e4_replication_tradeoff.csv")
    if not rows:
        return
    rf = [int(fnum(r["replicas"])) for r in rows]
    fig, ax = plt.subplots(figsize=(6, 4))
    ax.plot(rf, [fnum(r["worst_availability_lose_1_peer_percent"]) for r in rows], "o-",
            label="Worst case after losing 1 peer")
    ax.plot(rf, [fnum(r["worst_availability_lose_2_peers_percent"]) for r in rows], "s-",
            label="Worst case after losing 2 peers")
    ax.set_xticks(rf)
    ax.set_ylim(0, 105)
    ax2 = ax.twinx()
    ax2.plot(rf, [fnum(r["storage_overhead_x"]) for r in rows], "^--", color="tab:red",
             label="Storage overhead (x file size)")
    ax2.set_ylabel("Storage overhead (x file size)")
    lines = ax.get_legend_handles_labels()
    lines2 = ax2.get_legend_handles_labels()
    ax.legend(lines[0] + lines2[0], lines[1] + lines2[1], loc="center right", fontsize=8)
    finish(fig, ax, "Replication factor: availability vs storage (4 peers)",
           "Replicas per chunk", "Chunks still available (%)", "g6_replication_tradeoff.png")


def g7():
    rows = read("e5_chat_vs_loss.csv")
    if not rows:
        return
    x = [str(int(fnum(r["loss_percent"]))) for r in rows]
    fig, ax = plt.subplots(figsize=(6, 4))
    ax.bar(x, [fnum(r["seconds"]) for r in rows], color="tab:blue")
    for i, r in enumerate(rows):
        ax.text(i, fnum(r["seconds"]), "%s/%s delivered" % (r["messages_delivered"],
                r["messages_expected"]), ha="center", va="bottom", fontsize=8)
    finish(fig, ax, "Group chat (4 peers, all-to-all) completion time vs loss",
           "Packet loss (%)", "Time until all messages delivered (s)", "g7_chat_vs_loss.png")


if __name__ == "__main__":
    for f in (g1, g3, g4, g6, g7):
        f()
