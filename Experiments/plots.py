"""Plotting helpers shared by all experiments.

Typical use in an experiment:

    fig, (left, right) = plots.new_figure(2)
    plots.bar_chart(left, labels, means, stds, ylabel="Time (s)", title="Import time")
    plots.line_chart(right, {"A": (x, y)}, xlabel="t (s)", ylabel="MiB")
    plots.save(fig, "e2_something.png")
"""

import os
import statistics

import matplotlib

matplotlib.use("Agg")  # no screen needed (Docker)
import matplotlib.pyplot as plt  # noqa: E402

from Experiments.measure import RESULTS_DIR  # noqa: E402

# One colour per series, used in this order everywhere.
COLORS = ["#534AB7", "#1D9E75", "#D85A30", "#888780", "#BA7517", "#185FA5"]


# ---------------------------------------------------------------- data helpers


def mean_std(values):
    """Mean and standard deviation (0 if there is only one value)."""
    values = [v for v in values if v is not None]
    if not values:
        return 0, 0
    return statistics.mean(values), (statistics.stdev(values) if len(values) > 1 else 0)


def summarize(rows, group_key, value_key, groups=None):
    """Group result rows and return (groups, means, stds).

    Example: summarize(rows, "mode", "seconds") gives the mean import time per
    storage mode. `groups` fixes the order; by default the order of first
    appearance is used.
    """
    if groups is None:
        groups = list(dict.fromkeys(r[group_key] for r in rows))
    stats = [mean_std(r[value_key] for r in rows if r[group_key] == g) for g in groups]
    means = [s[0] for s in stats]
    stds = [s[1] for s in stats]
    return groups, means, stds


# ---------------------------------------------------------------- figures


def new_figure(ncols=1, width_per_plot=3.5, height=3):
    """Create a figure with `ncols` plots side by side."""
    fig, axes = plt.subplots(1, ncols, figsize=(width_per_plot * ncols, height))
    return fig, axes


def _style(ax, xlabel=None, ylabel=None, title=None):
    if xlabel:
        ax.set_xlabel(xlabel)
    if ylabel:
        ax.set_ylabel(ylabel)
    if title:
        ax.set_title(title)
    ax.spines[["top", "right"]].set_visible(False)


def bar_chart(
    ax, labels, means, stds=None, colors=None, xlabel=None, ylabel=None, title=None
):
    """One bar per label, with optional error bars (standard deviation)."""
    colors = colors or COLORS[: len(labels)]
    ax.bar(labels, means, yerr=stds, capsize=4 if stds else 0, color=colors)
    _style(ax, xlabel, ylabel, title)


def grouped_bar_chart(ax, labels, series, xlabel=None, ylabel=None, title=None):
    """Several bars per label.

    series: {"series name": (means, stds)}, each list in the order of `labels`.
    """
    n = len(series)
    width = 0.8 / n
    x = list(range(len(labels)))
    for i, (name, (means, stds)) in enumerate(series.items()):
        offset = (i - (n - 1) / 2) * width
        ax.bar(
            [xi + offset for xi in x],
            means,
            width,
            yerr=stds,
            capsize=4 if stds else 0,
            color=COLORS[i % len(COLORS)],
            label=name,
        )
    ax.set_xticks(x, labels)
    ax.legend(frameon=False, fontsize=8)
    _style(ax, xlabel, ylabel, title)


def line_chart(
    ax,
    series,
    xlabel=None,
    ylabel=None,
    title=None,
    markers=False,
    vlines=None,
    log_x=False,
):
    """One line per series.

    series: {"series name": (x_values, y_values)}
    vlines: optional {x_position: "label"} for vertical marker lines,
            e.g. the moment a long transaction is committed.
    """
    for i, (name, (x, y)) in enumerate(series.items()):
        ax.plot(
            x,
            y,
            "o-" if markers else "-",
            color=COLORS[i % len(COLORS)],
            label=name,
            markersize=4,
        )
    for j, (pos, label) in enumerate((vlines or {}).items()):
        ax.axvline(pos, ls="--", lw=0.8, color="gray")
        ax.annotate(
            label,
            (pos, 1),
            xycoords=("data", "axes fraction"),
            xytext=(3, -12 - 12 * j),
            textcoords="offset points",
            fontsize=8,
            color="gray",
        )
    if log_x:
        ax.set_xscale("log")
    if len(series) > 1:
        ax.legend(frameon=False, fontsize=8)
    _style(ax, xlabel, ylabel, title)


def save(fig, name):
    """Save the figure as results/<name> and close it."""
    os.makedirs(RESULTS_DIR, exist_ok=True)
    path = os.path.join(RESULTS_DIR, name)
    fig.tight_layout()
    fig.savefig(path, dpi=200)
    plt.close(fig)
    print(f"  wrote {path}")
    return path
