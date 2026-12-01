"""Charts of the series.sh runs: one image per setup, a 3x2 grid of EMQX/DB/client x CPU/memory.

Usage (needs matplotlib): plot.py <dir with <setup>-<series>.stats> [out dir]
A stats line: <container> <cpu>% <used> / <limit> <unix time>. The EMQX nodes are summed.
"""

import collections
import os
import re
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

SETUPS = [
    ("n1-sync", "1 node, sync writes (300 msg/s in, 30k/s out)"),
    ("n1-async", "1 node, async batched writes (3,000 msg/s in, 75k/s out)"),
    ("n3-sync", "3 nodes, sync writes (300 msg/s in, 30k/s out)"),
    ("n3-async", "3 nodes, async batched writes (3,000 msg/s in, 75k/s out)"),
]
SERIES = ["redis", "mysql", "postgresql", "plain"]
LABELS = {"plain": "regular delivery"}
COLORS = {"redis": "tab:red", "mysql": "tab:blue", "postgresql": "tab:green", "plain": "tab:gray"}
ROLES = [("emqx", "EMQX (sum of nodes)"), ("db", "Database"), ("client", "Load client")]
UNITS = {"B": 1 / 2**20, "KiB": 1 / 2**10, "kB": 1e3 / 2**20, "MiB": 1, "MB": 1e6 / 2**20,
         "GiB": 2**10, "GB": 1e9 / 2**20}


def mib(text):
    m = re.fullmatch(r"([\d.]+)([A-Za-z]+)", text)
    return float(m.group(1)) * UNITS[m.group(2)]


def role(container):
    name = container.removeprefix("omp-load-")
    return "emqx" if name.startswith("emqx") else name


def read(path):
    """Return {role: (times, cpu, mem)}, times in seconds from the first sample."""
    acc = collections.defaultdict(lambda: collections.defaultdict(lambda: [0.0, 0.0]))
    for line in open(path):
        f = line.split()
        if len(f) != 6:
            continue
        r, t = role(f[0]), float(f[5])
        acc[r][t][0] += float(f[1].rstrip("%"))
        acc[r][t][1] += mib(f[2])
    t0 = min(t for samples in acc.values() for t in samples)
    out = {}
    for r, samples in acc.items():
        ts = sorted(samples)
        out[r] = ([t - t0 for t in ts], [samples[t][0] for t in ts], [samples[t][1] for t in ts])
    return out


def main(src, dst):
    os.makedirs(dst, exist_ok=True)
    for setup, title in SETUPS:
        fig, axes = plt.subplots(3, 2, figsize=(14, 12), sharex=True)
        for series in SERIES:
            path = os.path.join(src, f"{setup}-{series}.stats")
            if not os.path.exists(path):
                continue
            data = read(path)
            for row, (r, _) in enumerate(ROLES):
                if r not in data:
                    continue
                ts, cpu, mem = data[r]
                label = LABELS.get(series, series)
                axes[row][0].plot(ts, cpu, label=label, color=COLORS[series])
                axes[row][1].plot(ts, mem, label=label, color=COLORS[series])
        for row, (_, name) in enumerate(ROLES):
            axes[row][0].set_ylabel(f"{name}\nCPU, % of one thread")
            axes[row][1].set_ylabel(f"{name}\nmemory, MiB")
            for ax in axes[row]:
                ax.grid(alpha=0.3)
                ax.set_ylim(bottom=0)
        for ax in axes[-1]:
            ax.set_xlabel("time, s")
        if axes[0][0].lines:
            axes[0][0].legend()
        fig.suptitle(title)
        fig.tight_layout()
        fig.savefig(os.path.join(dst, f"{setup}.png"), dpi=100)
        plt.close(fig)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else os.path.join(sys.argv[1], "charts"))
