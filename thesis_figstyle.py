"""One figure style for every thesis plot, Flink and NebulaStream alike.

An identical copy of this file lives in luftdaten-flink and in
NebulaStreamBenchmarking, so each repo's plot scripts still run on their own.
Change both copies together, or the two systems' figures drift apart again.

Figures are drawn at their PRINTED size: width = the thesis \\textwidth, fonts
in points as they will appear on paper. A figure drawn at 13 in and scaled
into a 5.8 in column shrinks its 9 pt labels to 4 pt; drawn at 5.8 in they stay
9 pt. Never scale these figures in LaTeX -- include them at their natural size
(\\includegraphics{...} with no width, or width=\\linewidth, which is the same).
"""
import matplotlib
import numpy as np

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import matplotlib.ticker  # noqa: E402,F401

# \textwidth of the thesis, from the \the\textwidth already used for
# plot_suite_common.py's --width-pt.
TEXTWIDTH_PT = 418.25368
TEXTWIDTH_IN = TEXTWIDTH_PT / 72.27

BASE_PT = 9
TICK_PT = 8
LEGEND_PT = 8
MIN_PT = 7  # nothing on any figure is smaller than this

# Height of one timeline panel, and the extra weight the latency panel gets
# (its log axis is the one the text reads values off).
PANEL_IN = 1.12
LATENCY_WEIGHT = 1.45
# Tallest a timeline may be: an A4 text block minus room for the caption.
MAX_HEIGHT_IN = 8.0

# Above this many points a series is rasterized; axes, ticks and text stay vector.
RASTER_THRESHOLD = 10_000

INK = "#0b0b0b"
INK_MUTED = "#52514e"
GRID = "#d8d7d2"
IDLE_BAND = "#e8e7e3"
# Flink job restarting (autoscaler rescale): no REST metrics exist in here.
# Warm, so it reads as a different thing from the grey "generator idle" band.
RESTART_BAND = "#f6dccb"
RESTART_LABEL = "job restarting — no Flink metrics"

# A sampling interval longer than GAP_FACTOR x the series' own median interval
# is a gap, and the line breaks there instead of drawing a straight segment
# across it. Per series, never one global constant: the Flink REST poller,
# the Kafka lag poller and metrics-server all sample at different rates.
GAP_FACTOR = 3.0

# Categorical palette, fixed order (colorblind-checked as a set). Identity
# follows the entity, never its rank in a filtered subset.
SERIES = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300"]

# One colour per METRIC, the same in every figure of both systems.
C_OFFERED = SERIES[0]
C_BACKLOG = SERIES[0]
C_P50 = SERIES[0]
C_P95 = SERIES[1]
C_MEAN = SERIES[2]
C_REFERENCE = INK_MUTED  # configured mean rate, resource requests

LW_DATA = 1.2
LW_SECONDARY = 1.0
LW_REFERENCE = 0.9

X_LABEL = "time since the generator started producing (s)"
X_LABEL_FALLBACK = "time since start of run (s)"  # runs without production_start_epoch
OFFERED_TITLE = "Offered load (records/s)"
Y_RATE = "records/s"
Y_RECORDS = "records"
# The panel title names the quantity, so the y label carries only the unit:
# a 9 pt "latency (ms, log scale)" is taller than a 7-panel figure's panel.
Y_LATENCY = "ms (log scale)"
Y_CPU = "millicores"
Y_MEM = "MiB"
Y_PCT = "% of wall time"

SETUP_LABELS = {
    "flink_static": "F-Static",
    "flink_auto": "F-Auto",
    "nes_single": "NES-Single",
    "nes_dist": "NES-Dist",
}


def apply():
    """Set the shared rcParams. Call before creating any figure."""
    plt.rcParams.update({
        "pdf.fonttype": 42,
        "ps.fonttype": 42,
        "font.family": "DejaVu Sans",
        "font.size": BASE_PT,
        "axes.titlesize": BASE_PT,
        "axes.labelsize": BASE_PT,
        "xtick.labelsize": TICK_PT,
        "ytick.labelsize": TICK_PT,
        "legend.fontsize": LEGEND_PT,
        "figure.titlesize": BASE_PT,
        "axes.linewidth": 0.6,
        "lines.linewidth": LW_DATA,
        "lines.markersize": 3.5,
        "grid.linewidth": 0.5,
        "xtick.major.width": 0.6,
        "ytick.major.width": 0.6,
        "xtick.major.size": 2.5,
        "ytick.major.size": 2.5,
        "legend.handlelength": 2.0,
        "legend.columnspacing": 1.2,
        "legend.borderaxespad": 0.3,
        "figure.facecolor": "white",
        "savefig.facecolor": "white",
    })


def style_axis(ax, ylabel=None, title=None):
    """Grid, spines, tick and label colours -- identical for every panel."""
    if ylabel:
        ax.set_ylabel(ylabel, color=INK_MUTED, fontsize=BASE_PT)
    if title:
        ax.set_title(title, color=INK, fontsize=BASE_PT, loc="left", pad=3)
    ax.grid(True, color=GRID, linewidth=0.5, alpha=0.9)
    ax.set_axisbelow(True)
    for spine in ("top", "right"):
        ax.spines[spine].set_visible(False)
    for spine in ("left", "bottom"):
        ax.spines[spine].set_color(GRID)
    ax.tick_params(colors=INK_MUTED, labelsize=TICK_PT)


def legend(ax, ncol=1, loc="upper right", **kw):
    return ax.legend(fontsize=LEGEND_PT, loc=loc, frameon=False, ncol=ncol,
                     labelcolor=INK_MUTED, **kw)


def legend_top(ax, ncol, handles=None, labels=None):
    """Legend in a strip ABOVE the plot area, between the panel title and the axes.

    Outside the axes, so no curve can ever sit under it -- an inside legend
    with reserved headroom still landed on a step at t=0 or a spike after a
    restart. The legend spans the full axes width (mode="expand"), so it never
    sticks out past the page edge, and the panel title is lifted by exactly
    the legend's measured height. Call it after style_axis() has set the title.
    """
    if handles is None:
        handles, labels = ax.get_legend_handles_labels()
    if not handles:
        return None
    # Balance the columns: 6 entries at ncol=5 would fill 3+3 column-major
    # into a ragged 5-wide grid; at ncol=3 they read as two full rows.
    rows = -(-len(handles) // ncol)
    ncol = -(-len(handles) // rows)
    leg = ax.legend(handles, labels, loc="lower left", bbox_to_anchor=(0, 1.0, 1, 0),
                    mode="expand", ncol=ncol, frameon=False, fontsize=LEGEND_PT,
                    labelcolor=INK_MUTED, borderaxespad=0.1, handlelength=1.8,
                    columnspacing=0.8, borderpad=0.1)
    fig = ax.figure
    height_pt = leg.get_window_extent(fig.canvas.get_renderer()).height * 72.0 / fig.dpi
    title = ax.get_title(loc="left")
    if title:
        ax.set_title(title, color=INK, fontsize=BASE_PT, loc="left", pad=height_pt + 4)
    return leg


def break_gaps(x, y, factor=GAP_FACTOR):
    """(x, y) with a NaN after every sample followed by an unusually long silence.

    A gap is an interval longer than `factor` x this series' median sampling
    interval. The NaN goes one median interval after the last sample -- where
    the next one was due -- so a line breaks there and a post-step holds the
    last value for exactly one sampling period, not across the whole gap.
    Data values are untouched; only the drawing of the hole changes.
    """
    x = np.asarray(x, dtype=float)
    y = np.asarray(y, dtype=float)
    if len(x) < 3:
        return x, y
    dx = np.diff(x)
    med = np.median(dx[dx > 0]) if (dx > 0).any() else 0.0
    if med <= 0:
        return x, y
    idx = np.nonzero(dx > factor * med)[0]
    if not len(idx):
        return x, y
    return (np.insert(x, idx + 1, x[idx] + med),
            np.insert(y, idx + 1, np.nan))


def gap_mask(x, grid, factor=GAP_FACTOR):
    """True for grid points that fall inside a gap of the series sampled at x.

    For code that resamples onto a common grid with np.interp, which would
    otherwise interpolate straight across the gap.
    """
    x = np.sort(np.asarray(x, dtype=float))
    grid = np.asarray(grid, dtype=float)
    mask = np.zeros(len(grid), dtype=bool)
    if len(x) < 3:
        return mask
    dx = np.diff(x)
    med = np.median(dx[dx > 0]) if (dx > 0).any() else 0.0
    if med <= 0:
        return mask
    for i in np.nonzero(dx > factor * med)[0]:
        mask |= (grid > x[i] + med) & (grid < x[i + 1])
    return mask


def compact_numbers(ax):
    """y ticks as 50k / 1.5M instead of a detached '1e6' offset label."""
    def fmt(v, _):
        a = abs(v)
        if a >= 1e6:
            return f"{v / 1e6:g}M"
        if a >= 1e3:
            return f"{v / 1e3:g}k"
        return f"{v:g}"
    ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(fmt))


def timeline_figure(panels, latency_last=True):
    """(fig, axes) for a stack of `panels` sharing x, at text width.

    The latency panel, when last, is LATENCY_WEIGHT taller than the others.
    """
    weights = [1.0] * panels
    if latency_last and panels:
        weights[-1] = LATENCY_WEIGHT
    # Tall stacks give up panel height, never font size, to fit the page.
    panel_in = min(PANEL_IN, (MAX_HEIGHT_IN - 0.35) / sum(weights))
    fig, axes = plt.subplots(
        panels, 1, figsize=(TEXTWIDTH_IN, panel_in * sum(weights) + 0.35),
        sharex=True, squeeze=False, gridspec_kw={"height_ratios": weights},
    )
    return fig, list(axes[:, 0])


def _rasterize_dense(fig):
    for ax in fig.axes:
        for line in ax.get_lines():
            if len(line.get_xdata(orig=False)) > RASTER_THRESHOLD:
                line.set_rasterized(True)
        for coll in ax.collections:
            offsets = coll.get_offsets()
            if offsets is not None and len(offsets) > RASTER_THRESHOLD:
                coll.set_rasterized(True)


def smallest_font_pt(fig):
    """Smallest text size actually on the figure, for the readability check."""
    sizes = [t.get_fontsize() for t in fig.findobj(matplotlib.text.Text)
             if t.get_text() and t.get_visible()]
    return min(sizes) if sizes else None


def save(fig, path):
    """Save at the drawn size. PDF for the thesis; any other extension works too."""
    _rasterize_dense(fig)
    small = smallest_font_pt(fig)
    if small is not None and small < MIN_PT:
        print(f"  warning: {path} has text at {small:g} pt (< {MIN_PT} pt)")
    fig.savefig(path, bbox_inches="tight", pad_inches=0.02, dpi=300)
    # bbox_inches="tight" grows the page to fit anything that sticks out --
    # a wide legend silently makes the figure wider than the text block, and
    # LaTeX then scales it down again. Report it instead.
    bbox = fig.get_tightbbox(fig.canvas.get_renderer())
    if bbox.width > TEXTWIDTH_IN + 0.05:
        print(f"  warning: {path} is {bbox.width:.2f} in wide (> text width "
              f"{TEXTWIDTH_IN:.2f} in)")
    plt.close(fig)
