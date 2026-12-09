"""Draw the report's experiment figures from the committed LM-037 analysis.

Every number comes from docs/experiments/lm037/analysis.json (means over the
valid trials, whiskers at min/max), the same data as the LM-037 SVG charts.
The figures are redrawn here only so that they are vector PDFs sized for an
IEEE column, with fonts that stay readable at 100 % zoom.

    python report/figures/make_figures.py [--analysis PATH] [--out DIR]
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
MODES = ("two_phase_commit", "saga")
LABEL = {"two_phase_commit": "2PC", "saga": "Saga"}
COLOR = {"two_phase_commit": "#257de0", "saga": "#f47230"}
HATCH = {"two_phase_commit": "", "saga": "////"}
FAULTS = ("coordinator-kill", "wallet-pause", "catalog-stop", "kafka-kill")
CONTENTION = ("balance-race", "last-unit-race")
COLUMN_IN = 3.5
FULL_IN = 7.16

plt.rcParams.update(
    {
        "font.family": "serif",
        "font.serif": ["Times New Roman", "Liberation Serif", "DejaVu Serif"],
        "font.size": 8,
        "axes.titlesize": 8,
        "axes.labelsize": 8,
        "xtick.labelsize": 7,
        "ytick.labelsize": 7,
        "legend.fontsize": 7,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.grid": True,
        "axes.grid.axis": "y",
        "grid.color": "#dddddd",
        "grid.linewidth": 0.5,
        "axes.axisbelow": True,
        "hatch.linewidth": 0.5,
        "hatch.color": "white",
        "pdf.fonttype": 42,
        "savefig.bbox": "tight",
        "savefig.pad_inches": 0.02,
    }
)


def load(path: Path) -> dict[tuple[str, str], dict]:
    return {(c["configuration"], c["mode"]): c for c in json.loads(path.read_text())}


def grouped(ax, cells, configs, metric, modes=MODES, fmt="{:.2f}", labels=None, annotate=True):
    """Bars of the mean with min/max whiskers; a missing cell is marked n/a."""
    width = 0.8 / len(modes)
    top = 0.0
    for i, mode in enumerate(modes):
        for j, config in enumerate(configs):
            cell = cells.get((config, mode))
            x = j + (i - (len(modes) - 1) / 2) * width
            mean = cell and cell.get(f"{metric}_mean")
            if mean is None:
                ax.text(x, 0, "n/a", ha="center", va="bottom", fontsize=6, color="#666666")
                continue
            lo, hi = cell[f"{metric}_min"], cell[f"{metric}_max"]
            ax.bar(
                x,
                mean,
                width * 0.92,
                color=COLOR[mode],
                hatch=HATCH[mode],
                edgecolor="white",
                linewidth=0.4,
                label=LABEL[mode] if j == 0 else None,
            )
            ax.errorbar(
                x,
                mean,
                yerr=[[mean - lo], [hi - mean]],
                fmt="none",
                ecolor="#191919",
                elinewidth=0.6,
                capsize=1.8,
            )
            if annotate:
                ax.text(x, hi, fmt.format(mean), ha="center", va="bottom", fontsize=5.5)
            top = max(top, hi)
    ax.set_xticks(range(len(configs)))
    ax.set_xticklabels(labels or configs)
    ax.set_ylim(0, top * 1.18 if top else 1)
    ax.tick_params(axis="x", length=0)


def legend(fig, ax) -> None:
    """One legend above the panels, so it never covers a bar."""
    handles, labels = ax.get_legend_handles_labels()
    fig.legend(
        handles,
        labels,
        loc="lower center",
        bbox_to_anchor=(0.5, 1.0),
        ncol=len(labels),
        frameon=False,
        borderaxespad=0.1,
    )


def save(fig, out: Path, name: str) -> None:
    fig.savefig(out / f"{name}.pdf")
    plt.close(fig)
    print(f"wrote {out / name}.pdf")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--analysis", type=Path, default=ROOT / "docs/experiments/lm037/analysis.json"
    )
    parser.add_argument("--out", type=Path, default=Path(__file__).resolve().parent)
    args = parser.parse_args()
    cells = load(args.analysis)
    out = args.out

    # Baseline: latency and successful throughput.
    fig, (a, b) = plt.subplots(1, 2, figsize=(COLUMN_IN, 1.75))
    grouped(a, cells, ("baseline",), "latency_seconds_avg", labels=[""])
    a.set_title("(a) Latency to terminal state")
    a.set_ylabel("seconds")
    grouped(b, cells, ("baseline",), "throughput_success_per_second", labels=[""])
    b.set_title("(b) Successful throughput")
    b.set_ylabel("successes per second")
    fig.tight_layout(w_pad=1.5)
    legend(fig, a)
    save(fig, out, "baseline")

    # Faults: acceptance, outage, time to healthy, latency.
    short = ["coord.\nkill", "wallet\npause", "catalog\nstop", "kafka\nkill"]
    fig, axes = plt.subplots(1, 3, figsize=(FULL_IN, 1.9))
    grouped(axes[0], cells, FAULTS, "acceptance_rate", labels=short, annotate=False)
    axes[0].set_title("(a) Acceptance rate (accepted / attempted)")
    axes[0].set_ylabel("fraction of requests")
    grouped(axes[1], cells, FAULTS, "outage_seconds_avg", fmt="{:.1f}", labels=short)
    axes[1].set_title("(b) Outage: inject until healthy")
    axes[1].set_ylabel("seconds")
    grouped(axes[2], cells, FAULTS, "time_to_healthy_seconds_avg", fmt="{:.1f}", labels=short)
    axes[2].set_title("(c) Time to healthy after cleanup")
    axes[2].set_ylabel("seconds")
    fig.tight_layout(w_pad=1.2)
    legend(fig, axes[0])
    save(fig, out, "faults")

    # Fault latency.
    fig, ax = plt.subplots(figsize=(COLUMN_IN, 1.8))
    grouped(
        ax,
        cells,
        ("baseline",) + FAULTS,
        "latency_seconds_avg",
        fmt="{:.2f}",
        labels=["base-\nline"] + short,
    )
    ax.set_ylabel("mean latency (seconds)")
    fig.tight_layout()
    legend(fig, ax)
    save(fig, out, "fault-latency")

    # Contention: offered load and drain time.
    fig, (a, b) = plt.subplots(1, 2, figsize=(COLUMN_IN, 1.8))
    races = ["balance\nrace", "last-unit\nrace"]
    grouped(a, cells, CONTENTION, "offered_per_second", fmt="{:.0f}", labels=races)
    a.set_title("(a) Offered load")
    a.set_ylabel("requests per second")
    grouped(b, cells, CONTENTION, "settle_seconds", fmt="{:.0f}", labels=races)
    b.set_title("(b) Settle time after load stops")
    b.set_ylabel("seconds")
    fig.tight_layout(w_pad=1.5)
    legend(fig, a)
    save(fig, out, "contention")

    # Protocol-specific costs: 2PC blocking and Saga compensations.
    two_pc = [c for c in dict.fromkeys(k[0] for k in cells) if (c, "two_phase_commit") in cells]
    saga = [c for c in dict.fromkeys(k[0] for k in cells) if (c, "saga") in cells]
    fig, (a, b) = plt.subplots(2, 1, figsize=(COLUMN_IN, 3.9))
    grouped(
        a,
        cells,
        two_pc,
        "blocking_seconds_avg",
        modes=("two_phase_commit",),
        fmt="{:.3f}",
        labels=two_pc,
    )
    a.set_title("(a) 2PC prepared-lock holding time")
    a.set_ylabel("seconds")
    grouped(b, cells, saga, "compensations", modes=("saga",), fmt="{:.0f}", labels=saga)
    b.set_title("(b) Saga compensations started")
    b.set_ylabel("per trial")
    for ax in (a, b):
        ax.tick_params(axis="x", labelsize=6)
        for label in ax.get_xticklabels():
            label.set_rotation(35)
            label.set_horizontalalignment("right")
            label.set_rotation_mode("anchor")
    fig.tight_layout(h_pad=1.0)
    save(fig, out, "protocol-costs")


if __name__ == "__main__":
    main()
