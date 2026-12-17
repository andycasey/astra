#!/usr/bin/env python3
"""Make QA plots from the Astra summary files (astraAllStar*, astraAllVisit*, mwmAll*).

These are sanity plots, not science plots: the goal is to see quickly when something is
badly wrong (labels off the grid, a calibration that did nothing, flags that never fire,
holes on the sky).

Conventions used by every figure
--------------------------------
* Everything is binned, never scattered: the files have up to ~15M rows.
* The grey layer underneath is every row in the HDU (log density).
* The coloured layer on top is the rows with ``flag_bad == False`` (if the file has no
  ``flag_bad`` column, every row counts as good and the figure says so).
* Axis limits are fixed per plot type (see ``KIEL_BOUNDS`` and friends), never taken from
  the data, so a blow-up cannot rescale the axes and hide everything else. Instead each
  panel prints how many good rows fell outside the axes or were non-finite.

Output goes to ``{save_dir}/{summary file stem}/{boss|apogee}/{plot}.png``, by default
``$MWM_ASTRA/{version}/validation/plots/``.

Gzipped files are decompressed once to local scratch (``--scratch-dir``) so that only
the needed columns are read from disk; the copy is deleted afterwards unless
``--keep-uncompressed`` is given.

Usage
-----
    python scripts/plot_astra_summary_files.py                        # every file
    python scripts/plot_astra_summary_files.py --only ASPCAP --only BossNet
    python scripts/plot_astra_summary_files.py --processes 4
    python scripts/plot_astra_summary_files.py --only MDwarfType --max-rows 200000  # quick test

On a compute node (all files; LineForest visit alone is ~15M rows, 500+ columns):

    sbatch --account=sdss-np --partition=sdss-np --nodes=1 --mem=0 --time=12:00:00 \\
        --wrap="python scripts/plot_astra_summary_files.py --processes 4"

Adding a pipeline
-----------------
Write a ``plots_<name>(d, ctx)`` function that calls the shared plotters and register it
in ``PRODUCT_PLOTS`` (and ``PIPELINE_MODELS`` for flag-bit names). Star and visit files
of the same pipeline share an entry.
"""

import argparse
import glob
import importlib
import math
import multiprocessing
import os
import re
import shutil
import subprocess
import sys
import time
import traceback

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
from matplotlib.colors import BoundaryNorm, LinearSegmentedColormap, ListedColormap, LogNorm, Normalize  # noqa: E402

import fitsio  # noqa: E402

from astra import __version__  # noqa: E402
from astra.utils import expand_path  # noqa: E402

SUMMARY_DIR = expand_path(f"$MWM_ASTRA/{__version__}/summary")
PLOTS_DIR = expand_path(f"$MWM_ASTRA/{__version__}/validation/plots")

# ----------------------------------------------------------------------------------------
# Plot bounds and styling
# ----------------------------------------------------------------------------------------

# (lo, hi) are always ascending; Kiel diagrams invert both axes when drawing.
KIEL_BOUNDS = {
    # APOGEE stellar-parameter pipelines (ASPCAP, ApogeeNet, AstroNN).
    "apogee": dict(teff=(3000, 8000), logg=(-0.5, 5.5), teff_log=False),
    # BOSS pipelines cover cool dwarfs through hot stars and white dwarfs (BossNet logg
    # reaches ~9), so Teff is on a log axis.
    "boss": dict(teff=(2500, 50000), logg=(-0.5, 9.5), teff_log=True),
    # SLAM is run on BOSS cool dwarfs: in 0.8.1, 99% of Teff is 2900-4100 K and logg 4.5-5.1.
    "slam": dict(teff=(2500, 6500), logg=(2.5, 6.5), teff_log=False),
    # White-dwarf pipelines. SnowWhite (0.8.1) fits Teff 4000-120000 K, logg 6.0-9.5;
    # Corv fits Teff 4000-35000 K, logg 7-9.
    "wd": dict(teff=(3000, 120000), logg=(6.0, 10.0), teff_log=True),
}
METALLICITY_CLIM = (-2.5, 0.5)
METALLICITY_XLIM = (-2.5, 0.75)
ALPHA_YLIM = (-0.3, 0.6)
XFE_YLIM = (-1.0, 1.0)
XFE_TEFF_XLIM = (3000, 7000)
DWARF_GIANT_LOGG = 3.8          # dwarfs: logg >= 3.8, giants: logg < 3.8
GAIA_HR_XLIM = (-0.5, 5.0)      # BP - RP
GAIA_HR_YLIM = (-3.0, 17.0)     # M_G (drawn inverted)
GAIA_HR_MIN_PLX_SNR = 5.0
SNR_XLIM = (1, 3000)

# Fixed histogram ranges for the label-histogram figure: label -> (lo, hi).
HIST_BOUNDS = {
    "teff": (2500, 20000), "raw_teff": (2500, 20000), "logg": (-1, 10), "raw_logg": (-1, 10),
    "fe_h": (-3, 1), "m_h_atm": (-3, 1), "alpha_m_atm": (-0.8, 1.0), "alpha_fe": (-0.8, 1.0),
    "v_micro": (0, 5), "v_sini": (0, 100), "mg_h": (-3, 1),
    "dist": (0, 20000), "a_k_mag": (-0.5, 3), "sub_type": (0, 13), "continuum": (0, 2000),
    "rchi2": (0, 50), "v_rad": (-500, 500), "bn_v_r": (-500, 500),
}

# Uncertainty-vs-SNR y limits (log axis).
UNC_YLIM = {"e_teff": (1, 1e4), "e_logg": (1e-3, 10), "e_fe_h": (1e-3, 10), "e_m_h_atm": (1e-3, 10),
            "e_alpha_m_atm": (1e-3, 10), "e_alpha_fe": (1e-3, 10), "e_v_rad": (1e-2, 1e3)}

LINEFOREST_STATISTICS = ("eqw", "abs", "detection_stat")

GREY_CMAP = LinearSegmentedColormap.from_list("qa_grey", ["#e3e3e3", "#6e6e6e"])
COUNT_CMAP = "viridis"
VALUE_CMAP = "plasma"
DPI = 150

HDU_LABELS = {1: "boss", 2: "apogee"}

# Pipeline key (lower-cased name in the file name) -> "module.Model" in astra.models,
# used only to name flag bits.
PIPELINE_MODELS = {
    "aspcap": "aspcap.ASPCAP",
    "apogeenet": "apogeenet.ApogeeNet",
    "astronn": "astronn.AstroNN",
    "astronndist": "astronn_dist.AstroNNdist",
    "bossnet": "bossnet.BossNet",
    "lineforest": "line_forest.LineForest",
    "mdwarftype": "mdwarftype.MDwarfType",
    "slam": "slam.Slam",
    "snowwhite": "snow_white.SnowWhite",
    "corv": "corv.Corv",
}

ASPCAP_ELEMENTS = ("c", "n", "o", "na", "mg", "al", "si", "p", "s", "k", "ca", "ti", "v",
                   "cr", "mn", "co", "ni", "cu", "ce", "nd")
ASTRONN_ELEMENTS = ("c", "c_1", "n", "o", "na", "mg", "al", "si", "p", "s", "k", "ca", "ti",
                    "ti_2", "v", "cr", "mn", "co", "ni")


# ----------------------------------------------------------------------------------------
# Data access
# ----------------------------------------------------------------------------------------

class HDUData:
    """Lazy, cached column access to one binary-table HDU."""

    # Columns kept in the cache between figures; everything else is dropped after each plot.
    PERSISTENT = {"ra", "dec", "l", "b", "telescope", "flag_bad"}

    def __init__(self, hdu, max_rows=None):
        self.hdu = hdu
        n = hdu.get_nrows()
        self.nrows = min(n, max_rows) if max_rows else n
        self._rows = np.arange(self.nrows) if (max_rows and max_rows < n) else None
        self.colnames = {c.lower(): c for c in hdu.get_colnames()}
        self._cache = {}

    def has(self, *cols):
        return all(c.lower() in self.colnames for c in cols)

    def raw(self, col):
        key = col.lower()
        if key not in self._cache:
            if key not in self.colnames:
                raise KeyError(f"column {col!r} not in HDU")
            self._cache[key] = self.hdu.read_column(self.colnames[key], rows=self._rows)
        return self._cache[key]

    def float(self, col):
        a = self.raw(col)
        if a.ndim != 1:
            raise ValueError(f"column {col!r} is not 1-D (shape {a.shape})")
        return np.asarray(a, dtype=float)

    def str(self, col):
        return np.char.strip(np.asarray(self.raw(col)).astype(str))

    def bool(self, col):
        return np.asarray(self.raw(col)).astype(bool)

    @property
    def has_flag_bad(self):
        return self.has("flag_bad")

    @property
    def good(self):
        if self.has_flag_bad:
            return ~self.bool("flag_bad")
        return np.ones(self.nrows, dtype=bool)

    def clear_cache(self):
        for k in list(self._cache):
            if k not in self.PERSISTENT:
                del self._cache[k]


class PlotContext:
    """Where figures go, how they are titled, and per-plot error handling."""

    def __init__(self, stem, hdu_label, outdir, summary_dir, pipeline_key, kind, data, dpi=DPI):
        self.stem = stem
        self.hdu_label = hdu_label
        self.outdir = outdir
        self.summary_dir = summary_dir
        self.pipeline_key = pipeline_key
        self.kind = kind  # "Star" or "Visit"
        self.data = data
        self.dpi = dpi
        self.made, self.skipped, self.failed = [], [], []

    @property
    def good_label(self):
        return "flag_bad = False" if self.data.has_flag_bad else "all rows (no flag_bad column)"

    def title(self, text):
        return f"{self.stem} [{self.hdu_label}] — {text}"

    def save(self, fig, name):
        os.makedirs(self.outdir, exist_ok=True)
        path = os.path.join(self.outdir, f"{name}.png")
        fig.savefig(path, dpi=self.dpi, bbox_inches="tight")
        plt.close(fig)
        self.made.append(name)
        log(f"    wrote {name}.png")

    def skip(self, name, reason):
        self.skipped.append((name, reason))
        log(f"    skip  {name}: {reason}")

    def run(self, name, func, *args, **kwargs):
        """Run one plot function; a failure is logged and does not stop the other plots."""
        try:
            func(self.data, self, name, *args, **kwargs)
        except Exception as exc:  # noqa: BLE001 - QA script: report and carry on
            plt.close("all")
            self.failed.append((name, repr(exc)))
            log(f"    FAIL  {name}: {exc!r}")
            traceback.print_exc()
        finally:
            self.data.clear_cache()


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


# ----------------------------------------------------------------------------------------
# Binning primitives
# ----------------------------------------------------------------------------------------

def _edges(lim, n, log_scale):
    lo, hi = lim
    return np.geomspace(lo, hi, n + 1) if log_scale else np.linspace(lo, hi, n + 1)


def _bin_index(v, edges):
    """Bin index of each value, -1 where outside the edges or non-finite."""
    i = np.searchsorted(edges, v, side="right") - 1
    i[v == edges[-1]] = len(edges) - 2  # include the upper edge
    i[~np.isfinite(v) | (i < 0) | (i >= len(edges) - 1)] = -1
    return i


def binned_statistic(ix, iy, shape, values=None, stat="count", min_count=1, ncat=None):
    """Fast 2D binned statistic. ix/iy are valid (>=0) bin indices.

    stat: "count", "median", "mean", or "mode" (values are integer category codes 0..ncat-1).
    Returns an array of ``shape`` with NaN in cells below ``min_count``.
    """
    flat = ix * shape[1] + iy
    ncells = shape[0] * shape[1]
    counts = np.bincount(flat, minlength=ncells)
    out = np.full(ncells, np.nan)
    ok = counts >= min_count
    if stat == "count":
        out[ok] = counts[ok]
    elif stat == "mean":
        sums = np.bincount(flat, weights=values, minlength=ncells)
        out[ok] = sums[ok] / counts[ok]
    elif stat == "median":
        order = np.lexsort((values, flat))
        fs, vs = flat[order], values[order]
        cells, start, n = np.unique(fs, return_index=True, return_counts=True)
        med = 0.5 * (vs[start + (n - 1) // 2] + vs[start + n // 2])
        keep = n >= min_count
        out[cells[keep]] = med[keep]
    elif stat == "mode":
        per = np.bincount(flat * ncat + values.astype(int), minlength=ncells * ncat).reshape(ncells, ncat)
        out[ok] = np.argmax(per[ok], axis=1)
    else:
        raise ValueError(stat)
    return out.reshape(shape)


def draw_binned(ax, x, y, fg, *, xlim, ylim, bins=150, xlog=False, ylog=False,
                invert_x=False, invert_y=False, c=None, stat="median", clim=None,
                cmap=None, norm=None, min_count=None, ncat=None, bg=None, annotate=True,
                set_limits=True):
    """Grey log-density of ``bg`` rows (default: all) under a coloured layer of ``fg`` rows.

    Without ``c`` the coloured layer is the log density of ``fg`` rows; with ``c`` it is
    the binned ``stat`` of ``c`` over ``fg`` rows. Returns the coloured mappable (or None).
    """
    x = np.asarray(x, float)
    y = np.asarray(y, float)
    if bg is None:
        bg = np.ones(len(x), dtype=bool)
    nb = (bins, bins) if np.isscalar(bins) else bins
    xe, ye = _edges(xlim, nb[0], xlog), _edges(ylim, nb[1], ylog)
    ix, iy = _bin_index(x, xe), _bin_index(y, ye)
    inside = (ix >= 0) & (iy >= 0)
    shape = (nb[0], nb[1])

    sel = bg & inside
    if sel.any():
        h = binned_statistic(ix[sel], iy[sel], shape)
        ax.pcolormesh(xe, ye, h.T, cmap=GREY_CMAP, norm=LogNorm(vmin=1, vmax=max(np.nanmax(h), 2)),
                      rasterized=True, zorder=1)

    finite_xy = np.isfinite(x) & np.isfinite(y)
    sel = fg & inside
    mappable = None
    if c is not None:
        c = np.asarray(c, float)
        sel &= np.isfinite(c)
    if sel.any():
        if c is None:
            h = binned_statistic(ix[sel], iy[sel], shape, min_count=min_count or 1)
            mappable = ax.pcolormesh(xe, ye, h.T, cmap=cmap or COUNT_CMAP,
                                     norm=norm or LogNorm(vmin=1, vmax=max(np.nanmax(h), 2)),
                                     rasterized=True, zorder=2)
        else:
            h = binned_statistic(ix[sel], iy[sel], shape, values=c[sel], stat=stat,
                                 min_count=min_count or (1 if stat == "mode" else 3), ncat=ncat)
            if norm is None:
                if isinstance(clim, str) and clim == "cells":  # limits from the binned values
                    lo, hi = robust_limits(h)
                else:
                    lo, hi = clim if clim is not None else robust_limits(c[sel])
                norm = Normalize(vmin=lo, vmax=hi)
            mappable = ax.pcolormesh(xe, ye, h.T, cmap=cmap or VALUE_CMAP, norm=norm,
                                     rasterized=True, zorder=2)

    if set_limits:  # not for Mollweide axes, which refuse set_xlim
        ax.set_xlim(*(xlim[::-1] if invert_x else xlim))
        ax.set_ylim(*(ylim[::-1] if invert_y else ylim))
        if xlog:
            ax.set_xscale("log")
        if ylog:
            ax.set_yscale("log")

    if annotate:
        n_fg = int(fg.sum())
        n_nonfinite = int((fg & ~finite_xy).sum())
        n_out = int((fg & finite_xy & ~inside).sum())
        text = f"all: {len(x):,}   colour: {n_fg:,}"
        if n_out or n_nonfinite:
            text += f"\ncolour off-axes: {n_out:,}   no value (NaN): {n_nonfinite:,}"
        ax.text(0.02, 0.98, text, transform=ax.transAxes, va="top", ha="left", fontsize=7,
                zorder=5, bbox=dict(boxstyle="round,pad=0.25", fc="white", ec="none", alpha=0.8))
    return mappable


def robust_limits(v, lo=2, hi=98):
    v = np.asarray(v, float)
    v = v[np.isfinite(v)]
    if v.size == 0:
        return 0.0, 1.0
    a, b = np.percentile(v, [lo, hi])
    if a == b:
        a, b = a - 0.5, b + 0.5
    return float(a), float(b)


def colorbar(fig, mappable, ax, label, **kwargs):
    if mappable is not None:
        fig.colorbar(mappable, ax=ax, label=label, **kwargs)


def kiel_axes_labels(ax, teff_label="Teff [K]", logg_label="logg"):
    ax.set_xlabel(teff_label)
    ax.set_ylabel(logg_label)


# ----------------------------------------------------------------------------------------
# Sky primitives (matplotlib Mollweide, binned in projection coordinates)
# ----------------------------------------------------------------------------------------

def sky_x(lon_deg, center):
    """Longitude (deg) -> Mollweide x (rad), longitude increasing to the left."""
    return -np.radians(((np.asarray(lon_deg, float) - center + 180.0) % 360.0) - 180.0)


def setup_sky_axes(ax, center, lon_name):
    ticks = np.arange(-150, 181, 60)
    ax.set_xticks(np.radians(ticks))
    ax.set_xticklabels([f"{(center - t) % 360:.0f}°" for t in ticks], fontsize=7)
    ax.tick_params(axis="y", labelsize=7)
    ax.grid(True, lw=0.3, color="0.6", zorder=0)
    ax.set_xlabel(lon_name, fontsize=8)


COORDS = {
    "equatorial": dict(lon="ra", lat="dec", center=180.0, lon_name="RA", lat_name="Dec"),
    "galactic": dict(lon="l", lat="b", center=0.0, lon_name="l", lat_name="b"),
}


def draw_sky(ax, d, frame, fg, *, cell_deg=1.0, c=None, stat="median", clim=None, cmap=None,
             norm=None, min_count=None, bg=None, annotate=True):
    co = COORDS[frame]
    x = sky_x(d.float(co["lon"]), co["center"])
    y = np.radians(d.float(co["lat"]))
    nx, ny = int(round(360 / cell_deg)), int(round(180 / cell_deg))
    m = draw_binned(ax, x, y, fg, xlim=(-np.pi, np.pi), ylim=(-np.pi / 2, np.pi / 2), bins=(nx, ny),
                    c=c, stat=stat, clim=clim, cmap=cmap, norm=norm, min_count=min_count, bg=bg,
                    annotate=annotate, set_limits=False)
    setup_sky_axes(ax, co["center"], co["lon_name"])
    return m


def telescope_groups(d):
    """[('all', mask), ('apo25m', mask), ...] for the telescopes present."""
    groups = [("all telescopes", np.ones(d.nrows, dtype=bool))]
    if d.has("telescope"):
        tel = np.char.lower(d.str("telescope"))
        for t in sorted(set(tel.tolist()) - {""}):
            groups.append((t, tel == t))
        if (tel == "").any():
            groups.append(("no telescope", tel == ""))
    return groups


def sky_grid_figure(npanels, ncols, panel_w=5.0, panel_h=3.6):
    nrows = math.ceil(npanels / ncols)
    fig = plt.figure(figsize=(panel_w * ncols, panel_h * nrows))
    fig.subplots_adjust(hspace=0.45, wspace=0.12)
    axes = [fig.add_subplot(nrows, ncols, i + 1, projection="mollweide") for i in range(npanels)]
    return fig, axes


# ----------------------------------------------------------------------------------------
# Shared plot functions. Signature: (d, ctx, name, ...).
# ----------------------------------------------------------------------------------------

def plot_sky(d, ctx, name, frame="equatorial", fg=None, fg_label=None):
    """Source density on the sky, one panel for all telescopes plus one per telescope.

    ``fg`` overrides the coloured rows (default: good rows), e.g. only rows with a result.
    """
    co = COORDS[frame]
    if not d.has(co["lon"], co["lat"]):
        return ctx.skip(name, f"no {co['lon']}/{co['lat']} columns")
    good = d.good if fg is None else fg
    groups = telescope_groups(d)
    fig, axes = sky_grid_figure(len(groups), ncols=min(2, len(groups)))
    for ax, (label, mask) in zip(axes, groups):
        m = draw_sky(ax, d, frame, good & mask, bg=mask, annotate=False)
        ax.set_title(f"{label}   (all {int(mask.sum()):,}; colour {int((good & mask).sum()):,})",
                     fontsize=9, pad=12)
        colorbar(fig, m, ax, f"N ({fg_label or ctx.good_label}) per 1° cell",
                 orientation="horizontal", shrink=0.6, pad=0.1)
    fig.suptitle(ctx.title(f"sky ({frame}); grey = all rows"), fontsize=10)
    ctx.save(fig, name)


def plot_flag_bad_fraction_sky(d, ctx, name):
    """Fraction of rows with flag_bad set per sky cell, equatorial and galactic."""
    if not d.has_flag_bad:
        return ctx.skip(name, "no flag_bad column")
    bad = d.bool("flag_bad").astype(float)
    every = np.ones(d.nrows, dtype=bool)
    fig, axes = sky_grid_figure(2, ncols=2)
    for ax, frame in zip(axes, ("equatorial", "galactic")):
        if not d.has(COORDS[frame]["lon"], COORDS[frame]["lat"]):
            ax.set_visible(False)
            continue
        m = draw_sky(ax, d, frame, every, cell_deg=2.0, c=bad, stat="mean", clim=(0, 1),
                     cmap="magma", min_count=3, annotate=False)
        ax.set_title(frame, fontsize=9, pad=12)
        colorbar(fig, m, ax, "fraction flag_bad", orientation="horizontal", shrink=0.6, pad=0.1)
    fig.suptitle(ctx.title(f"flag_bad fraction per 2° cell (overall {bad.mean():.1%})"), fontsize=10)
    ctx.save(fig, name)


def plot_kiel(d, ctx, name, *, teff="teff", logg="logg", bounds="apogee", color=None,
              clim=None, clabel=None, cmap=None, title=None):
    if not d.has(teff, logg):
        return ctx.skip(name, f"no {teff}/{logg} columns")
    t, g = d.float(teff), d.float(logg)
    if not (np.isfinite(t) & np.isfinite(g)).any():
        return ctx.skip(name, f"{teff}/{logg} have no finite values")
    c = None
    if color is not None:
        if not d.has(color):
            return ctx.skip(name, f"no {color} column")
        c = d.float(color)
    b = KIEL_BOUNDS[bounds]
    fig, ax = plt.subplots(figsize=(6.5, 5.2))
    m = draw_binned(ax, t, g, d.good, xlim=b["teff"], ylim=b["logg"], xlog=b["teff_log"],
                    invert_x=True, invert_y=True, c=c, clim=clim, cmap=cmap)
    kiel_axes_labels(ax, teff_label=teff, logg_label=logg)
    colorbar(fig, m, ax, clabel or (color if color else f"N ({ctx.good_label})"))
    ax.set_title(ctx.title(title or f"Kiel diagram ({teff}, {logg})"), fontsize=9)
    ctx.save(fig, name)


def plot_xy(d, ctx, name, *, x, y, xlim, ylim, xlabel=None, ylabel=None, title=None,
            xlog=False, ylog=False, fg=None, one_to_one=False, bins=150):
    """Generic binned x-y plot. ``x``/``y`` are column names or (label, array) tuples."""
    xa, xl = _resolve(d, x)
    ya, yl = _resolve(d, y)
    if xa is None or ya is None:
        return ctx.skip(name, f"missing {x if xa is None else y}")
    fig, ax = plt.subplots(figsize=(6.5, 5.2))
    m = draw_binned(ax, xa, ya, d.good if fg is None else fg, xlim=xlim, ylim=ylim,
                    xlog=xlog, ylog=ylog, bins=bins)
    if one_to_one:
        lo, hi = max(xlim[0], ylim[0]), min(xlim[1], ylim[1])
        ax.plot([lo, hi], [lo, hi], color="k", lw=0.7, ls="--", zorder=4)
    ax.set_xlabel(xlabel or xl)
    ax.set_ylabel(ylabel or yl)
    colorbar(fig, m, ax, f"N ({ctx.good_label})")
    ax.set_title(ctx.title(title or f"{yl} vs {xl}"), fontsize=9)
    ctx.save(fig, name)


def _resolve(d, spec):
    if isinstance(spec, tuple):
        return spec[1], spec[0]
    if not d.has(spec):
        return None, spec
    return d.float(spec), spec


def plot_xfe_vs_teff(d, ctx, name, *, elements, giants):
    """[X/Fe] = x_h - fe_h vs Teff, one panel per element, for dwarfs or giants."""
    if not d.has("teff", "logg", "fe_h"):
        return ctx.skip(name, "no teff/logg/fe_h")
    cols = [e for e in elements if d.has(f"{e}_h")]
    if not cols:
        return ctx.skip(name, "no x_h columns")
    teff, logg, fe_h = d.float("teff"), d.float("logg"), d.float("fe_h")
    sel = (logg < DWARF_GIANT_LOGG) if giants else (logg >= DWARF_GIANT_LOGG)
    good = d.good & sel
    ncols = 5
    nrows = math.ceil(len(cols) / ncols)
    fig, axes = plt.subplots(nrows, ncols, figsize=(3.6 * ncols, 2.9 * nrows), squeeze=False,
                             sharex=True, sharey=True)
    for ax, e in zip(axes.flat, cols):
        xfe = d.float(f"{e}_h") - fe_h
        m = draw_binned(ax, teff, xfe, good, bg=sel, xlim=XFE_TEFF_XLIM, ylim=XFE_YLIM,
                        invert_x=True, bins=100)
        ax.axhline(0, color="k", lw=0.4, zorder=4)
        ax.set_title(f"[{e.replace('_', '')}/Fe]".title().replace("Fe]", "Fe]"), fontsize=9)
        colorbar(fig, m, ax, None, pad=0.01)
    for ax in axes.flat[len(cols):]:
        ax.set_visible(False)
    for ax in axes[-1]:
        ax.set_xlabel("teff")
    for ax in axes[:, 0]:
        ax.set_ylabel("[X/Fe]")
    which = f"giants (logg < {DWARF_GIANT_LOGG})" if giants else f"dwarfs (logg ≥ {DWARF_GIANT_LOGG})"
    fig.suptitle(ctx.title(f"[X/Fe] vs Teff, {which}; grey = all {which.split()[0]}"), fontsize=10)
    ctx.save(fig, name)


def plot_label_histograms(d, ctx, name, labels):
    """Per label: bounded linear histogram (left) and full-range signed-log histogram (right).

    The right-hand panel is there to expose blow-ups (e.g. 1e11 K) that fixed axes hide.
    """
    labels = [lab for lab in labels if d.has(lab)]
    if not labels:
        return ctx.skip(name, "none of the labels present")
    good = d.good
    fig, axes = plt.subplots(len(labels), 2, figsize=(11, 2.4 * len(labels)), squeeze=False)
    for (ax_lin, ax_log), lab in zip(axes, labels):
        v = d.float(lab)
        finite = np.isfinite(v)
        lo, hi = HIST_BOUNDS.get(lab, robust_limits(v[good & finite], 0.5, 99.5))
        bins = np.linspace(lo, hi, 121)
        ax_lin.hist(v[finite], bins=bins, color="0.75", label="all")
        ax_lin.hist(v[finite & good], bins=bins, histtype="step", color="C0", lw=1.2,
                    label=ctx.good_label)
        ax_lin.set_yscale("log")
        ax_lin.set_xlabel(lab)
        n_lo = int((good & finite & (v < lo)).sum())
        n_hi = int((good & finite & (v > hi)).sum())
        n_nan = int((good & ~finite).sum())
        ax_lin.text(0.01, 0.97, f"good < {lo:g}: {n_lo:,}\ngood > {hi:g}: {n_hi:,}\ngood non-finite: {n_nan:,}",
                    transform=ax_lin.transAxes, va="top", fontsize=7)

        s = np.sign(v) * np.log10(1 + np.abs(v))
        sf = s[finite]
        if sf.size:
            sb = np.linspace(sf.min(), sf.max() if sf.max() > sf.min() else sf.min() + 1, 121)
            ax_log.hist(sf, bins=sb, color="0.75")
            ax_log.hist(s[finite & good], bins=sb, histtype="step", color="C0", lw=1.2)
        ax_log.set_yscale("log")
        ax_log.set_xlabel(f"sign({lab}) · log10(1 + |{lab}|)   [full range]")
        if finite.any():
            ax_log.text(0.01, 0.97, f"min {np.nanmin(v[finite]):.4g}\nmax {np.nanmax(v[finite]):.4g}",
                        transform=ax_log.transAxes, va="top", fontsize=7)
    axes[0, 0].legend(fontsize=7, loc="upper right")
    fig.suptitle(ctx.title("label histograms (grey = all, blue = good)"), fontsize=10)
    fig.tight_layout()
    ctx.save(fig, name)


def plot_uncertainty_vs_snr(d, ctx, name, labels):
    pairs = [lab for lab in labels if d.has(lab, f"e_{lab}")]
    if not pairs or not d.has("snr"):
        return ctx.skip(name, "no snr or e_<label> columns")
    snr = d.float("snr")
    fig, axes = plt.subplots(1, len(pairs), figsize=(4.8 * len(pairs), 4.2), squeeze=False)
    for ax, lab in zip(axes[0], pairs):
        e = d.float(f"e_{lab}")
        m = draw_binned(ax, snr, e, d.good, xlim=SNR_XLIM, ylim=UNC_YLIM.get(f"e_{lab}", (1e-3, 10)),
                        xlog=True, ylog=True, bins=120)
        ax.set_xlabel("snr")
        ax.set_ylabel(f"e_{lab}")
        colorbar(fig, m, ax, None)
    fig.suptitle(ctx.title("uncertainty vs SNR"), fontsize=10)
    fig.tight_layout()
    ctx.save(fig, name)


def flag_bit_names(pipeline_key, field):
    """{bit: flag name} for a BitField on the pipeline's model, {} if unknown."""
    path = PIPELINE_MODELS.get(pipeline_key)
    if path is None:
        return {}
    try:
        module, cls = path.rsplit(".", 1)
        model = getattr(importlib.import_module(f"astra.models.{module}"), cls)
    except Exception:  # noqa: BLE001
        return {}
    names = {}
    for klass in reversed(model.__mro__):
        for attr_name, attr in vars(klass).items():
            f = getattr(attr, "_field", None)
            if attr_name.startswith("flag_") and getattr(f, "name", None) == field:
                names[int(attr._value).bit_length() - 1] = attr_name
    return names


def pipeline_flag_columns(d, pipeline_key):
    """The pipeline's own *_flags columns (not the source/spectrum ones)."""
    path = PIPELINE_MODELS.get(pipeline_key)
    if path is None:
        return []
    module, cls = path.rsplit(".", 1)
    model = getattr(importlib.import_module(f"astra.models.{module}"), cls)
    return [f for f in model._meta.fields if f.endswith("_flags") and d.has(f)]


def plot_flag_bits(d, ctx, name, columns):
    """Fraction of rows with each bit set, one panel per flag column."""
    if not columns:
        return ctx.skip(name, "no pipeline flag columns")
    panels = []
    for col in columns:
        v = np.asarray(d.raw(col)).astype(np.int64)
        names = flag_bit_names(ctx.pipeline_key, col)
        n_neg = int((v < 0).sum())
        vpos = v[v >= 0]
        nbits = max([int(vpos.max()).bit_length() if vpos.size else 0] + [b + 1 for b in names])
        rows = []
        for b in range(nbits):
            n = int(np.count_nonzero(vpos & (1 << b)))
            if n or b in names:
                rows.append((b, names.get(b, f"bit {b}"), n))
        panels.append((col, rows, n_neg))
        d.clear_cache()
    heights = [max(len(r), 1) * 0.22 + 0.8 for _, r, _ in panels]
    fig, axes = plt.subplots(len(panels), 1, figsize=(9, sum(heights)), squeeze=False,
                             gridspec_kw=dict(height_ratios=heights))
    for ax, (col, rows, n_neg) in zip(axes[:, 0], panels):
        if not rows:
            ax.text(0.5, 0.5, "no bits set", ha="center", va="center", transform=ax.transAxes)
            ax.set_yticks([])
        else:
            frac = np.array([n for *_, n in rows]) / d.nrows
            y = np.arange(len(rows))
            ax.barh(y, frac, color="C0")
            ax.set_yticks(y)
            ax.set_yticklabels([f"{b}: {lab}" for b, lab, _ in rows], fontsize=7)
            ax.invert_yaxis()
            for yi, (_, _, n), f in zip(y, rows, frac):
                ax.text(f, yi, f" {f:.2%} ({n:,})", va="center", fontsize=6)
            ax.set_xlim(0, max(frac.max() * 1.35, 0.01))
        title = f"{col}" + (f"   ({n_neg:,} negative values)" if n_neg else "")
        ax.set_title(title, fontsize=8, loc="left")
        ax.tick_params(axis="x", labelsize=7)
    axes[-1, 0].set_xlabel(f"fraction of all {d.nrows:,} rows")
    fig.suptitle(ctx.title("flag bits set"), fontsize=10)
    fig.tight_layout()
    ctx.save(fig, name)


def gaia_hr(d):
    """(bp_rp, M_G, has_plx, plx_snr_ok) or None if columns are missing."""
    if not d.has("g_mag", "bp_mag", "rp_mag", "plx", "e_plx"):
        return None
    plx, e_plx = d.float("plx"), d.float("e_plx")
    with np.errstate(invalid="ignore", divide="ignore"):
        abs_g = d.float("g_mag") + 5 * np.log10(plx) - 10  # plx in mas
        bp_rp = d.float("bp_mag") - d.float("rp_mag")
        has_plx = plx > 0
        snr_ok = has_plx & (plx / e_plx > GAIA_HR_MIN_PLX_SNR)
    return bp_rp, abs_g, has_plx, snr_ok


def plot_gaia_hr(d, ctx, name, *, color=None, categorical=False, log_color=False, fg=None,
                 title=None, clabel=None):
    hr = gaia_hr(d)
    if hr is None:
        return ctx.skip(name, "no Gaia photometry/parallax columns")
    bp_rp, abs_g, has_plx, snr_ok = hr
    fg_mask = (d.good if fg is None else fg) & snr_ok
    fig, ax = plt.subplots(figsize=(6.5, 6))
    kw = dict(xlim=GAIA_HR_XLIM, ylim=GAIA_HR_YLIM, invert_y=True, bg=has_plx, bins=140)
    if color is None:
        m = draw_binned(ax, bp_rp, abs_g, fg_mask, **kw)
        colorbar(fig, m, ax, clabel or "N")
    elif categorical:
        labels = d.str(color)
        cats = sorted(set(labels[fg_mask].tolist()) - {""}, key=spectral_type_sort_key)
        if not cats:
            plt.close(fig)
            return ctx.skip(name, f"no {color} values among coloured rows")
        code = np.full(d.nrows, np.nan)
        for i, cat in enumerate(cats):
            code[labels == cat] = i
        cmap = ListedColormap(plt.get_cmap("turbo")(np.linspace(0, 1, len(cats))))
        norm = BoundaryNorm(np.arange(len(cats) + 1) - 0.5, len(cats))
        m = draw_binned(ax, bp_rp, abs_g, fg_mask, c=code, stat="mode", ncat=len(cats),
                        cmap=cmap, norm=norm, **kw)
        cb = fig.colorbar(m, ax=ax, ticks=np.arange(len(cats)), label=f"most common {color} in cell")
        step = max(1, len(cats) // 25)
        cb.set_ticks(np.arange(len(cats))[::step])
        cb.set_ticklabels(cats[::step], fontsize=6)
    else:
        if not d.has(color):
            plt.close(fig)
            return ctx.skip(name, f"no {color} column")
        c = d.float(color)
        if log_color:
            with np.errstate(invalid="ignore", divide="ignore"):
                c = np.where(c > 0, np.log10(c), np.nan)
        m = draw_binned(ax, bp_rp, abs_g, fg_mask, c=c, **kw)
        colorbar(fig, m, ax, clabel or (f"median log10({color})" if log_color else f"median {color}"))
    ax.set_xlabel("BP − RP")
    ax.set_ylabel("M_G = G + 5 log10(plx/mas) − 10")
    ax.set_title(ctx.title(title or "Gaia HR diagram") +
                 f"\ngrey: plx > 0; colour: {ctx.good_label if fg is None else 'see title'}, "
                 f"plx/e_plx > {GAIA_HR_MIN_PLX_SNR:g}", fontsize=8)
    ctx.save(fig, name)


def spectral_type_sort_key(s):
    """Sort 'K5.0' < 'M0.0' < 'M0.5' < ... ; anything unparseable goes last."""
    order = "OBAFGKMLTY"
    m = re.match(r"^([A-Za-z])\s*([0-9.]+)", s)
    if not m or m.group(1).upper() not in order:
        return (99, 0.0, s)
    try:
        return (order.index(m.group(1).upper()), float(m.group(2)), s)
    except ValueError:
        return (order.index(m.group(1).upper()), 0.0, s)


def plot_sky_median_grid(d, ctx, name, *, quantities, frame, cell_deg=3.0, ncols=6, title=""):
    """One small sky panel per quantity, coloured by the median of good rows in each cell.

    ``quantities`` is a list of (panel title, column name).
    """
    co = COORDS[frame]
    quantities = [(t, col) for t, col in quantities if d.has(col)]
    if not quantities or not d.has(co["lon"], co["lat"]):
        return ctx.skip(name, "no columns to plot")
    good = d.good
    fig, axes = sky_grid_figure(len(quantities), ncols=ncols, panel_w=3.6, panel_h=2.3)
    for ax, (label, col) in zip(axes, quantities):
        v = d.float(col)
        n = int((good & np.isfinite(v)).sum())
        if n == 0:
            ax.set_title(f"{label} (no finite values)", fontsize=7)
            setup_sky_axes(ax, co["center"], "")
            continue
        m = draw_sky(ax, d, frame, good, cell_deg=cell_deg, c=v, min_count=3,
                     clim="cells", bg=np.isfinite(v), annotate=False)
        ax.set_title(f"{label}  (N={n:,})", fontsize=7)
        ax.set_xticklabels([])
        ax.set_yticklabels([])
        ax.set_xlabel("")
        if m is not None:
            cb = fig.colorbar(m, ax=ax, orientation="horizontal", shrink=0.7, pad=0.04)
            cb.ax.tick_params(labelsize=6)
        d.clear_cache()
    fig.suptitle(ctx.title(f"{title} ({frame}, median per {cell_deg:g}° cell, colour limits = 2–98% "
                           f"of cell medians; grey = cells with any finite value)"), fontsize=11, y=0.93)
    ctx.save(fig, name)


def plot_kiel_by_class(d, ctx, name, *, classes, prob_of, bounds="wd", min_n=5, teff=None,
                       logg=None, title=""):
    """Kiel diagram per class, coloured by the median probability of that class.

    ``classes``: array of class labels per row. ``prob_of(cls)`` returns the probability
    array for a class or None.
    """
    teff = d.float("teff") if teff is None else teff
    logg = d.float("logg") if logg is None else logg
    good = d.good
    finite = np.isfinite(teff) & np.isfinite(logg)
    names, counts = np.unique(classes[finite & (classes != "")], return_counts=True)
    order = np.argsort(-counts)
    panels = [(names[i], counts[i]) for i in order if counts[i] >= min_n and prob_of(names[i]) is not None]
    if not panels:
        return ctx.skip(name, "no classes with probabilities and finite teff/logg")
    b = KIEL_BOUNDS[bounds]
    ncols = min(4, len(panels))
    nrows = math.ceil(len(panels) / ncols)
    fig, axes = plt.subplots(nrows, ncols, figsize=(4.4 * ncols, 3.8 * nrows), squeeze=False)
    for ax, (cls, n) in zip(axes.flat, panels):
        m = draw_binned(ax, teff, logg, good & (classes == cls), c=prob_of(cls), clim=(0, 1),
                        xlim=b["teff"], ylim=b["logg"], xlog=b["teff_log"], invert_x=True,
                        invert_y=True, bins=60, min_count=1, cmap="magma")
        ax.set_title(f"{cls} (N={n:,})", fontsize=9)
        kiel_axes_labels(ax)
        colorbar(fig, m, ax, f"median p_{cls.lower()}")
    for ax in axes.flat[len(panels):]:
        ax.set_visible(False)
    fig.suptitle(ctx.title(f"Kiel diagram per class {title}; grey = all classes"), fontsize=10)
    fig.tight_layout()
    ctx.save(fig, name)


def plot_gaia_hr_by_class(d, ctx, name, *, classes, prob_of, min_n=20, max_panels=16, title=""):
    """Gaia HR diagram per class, coloured by the median probability of that class."""
    hr = gaia_hr(d)
    if hr is None:
        return ctx.skip(name, "no Gaia photometry/parallax columns")
    bp_rp, abs_g, has_plx, snr_ok = hr
    good = d.good & snr_ok
    names, counts = np.unique(classes[good & (classes != "")], return_counts=True)
    order = np.argsort(-counts)
    panels = [(names[i], counts[i]) for i in order
              if counts[i] >= min_n and prob_of(names[i]) is not None][:max_panels]
    if not panels:
        return ctx.skip(name, "no classes with probabilities and good parallaxes")
    ncols = min(4, len(panels))
    nrows = math.ceil(len(panels) / ncols)
    fig, axes = plt.subplots(nrows, ncols, figsize=(4.4 * ncols, 4.2 * nrows), squeeze=False)
    for ax, (cls, n) in zip(axes.flat, panels):
        m = draw_binned(ax, bp_rp, abs_g, good & (classes == cls), c=prob_of(cls), clim=(0, 1),
                        xlim=GAIA_HR_XLIM, ylim=GAIA_HR_YLIM, invert_y=True, bg=has_plx,
                        bins=90, min_count=1, cmap="magma")
        ax.set_title(f"{cls} (N={n:,})", fontsize=9)
        ax.set_xlabel("BP − RP")
        ax.set_ylabel("M_G")
        colorbar(fig, m, ax, f"median p_{cls.lower()}")
    for ax in axes.flat[len(panels):]:
        ax.set_visible(False)
    fig.suptitle(ctx.title(f"Gaia HR per class {title}; grey = all rows with plx > 0; "
                           f"colour needs plx/e_plx > {GAIA_HR_MIN_PLX_SNR:g}"), fontsize=10)
    fig.tight_layout()
    ctx.save(fig, name)


# ----------------------------------------------------------------------------------------
# White-dwarf class helpers
# ----------------------------------------------------------------------------------------

def primary_wd_class(raw):
    """'DA' -> 'DA'; 'DA:' -> 'DA' (uncertain); 'DZ/DA' or "['DZ/DA']" -> 'DZ' (first listed).

    0.6.0 wrote mixed classes as "['DA/DB']"; 0.8.1 writes them as 'DA/DB'.
    """
    s = raw.strip().strip("[]'\" ")
    return s.split("/")[0].rstrip(":").strip()


def wd_classes(labels):
    return np.array([primary_wd_class(s) for s in labels.tolist()])


def wd_prob_getter(data, nrows=None, index=None):
    """Return prob_of(cls) for a SnowWhite HDU. With ``index``, map rows through it."""
    def prob_of(cls):
        col = f"p_{cls.lower()}"
        if not data.has(col):
            return None
        p = data.float(col)
        if index is None:
            return p
        out = np.full(nrows, np.nan)
        ok = index >= 0
        out[ok] = p[index[ok]]
        return out
    return prob_of


# ----------------------------------------------------------------------------------------
# Per-product plot lists
# ----------------------------------------------------------------------------------------

def common_plots(d, ctx, *, hist_labels=(), unc_labels=()):
    ctx.run("sky_equatorial", plot_sky, frame="equatorial")
    ctx.run("sky_galactic", plot_sky, frame="galactic")
    ctx.run("flag_bad_fraction_sky", plot_flag_bad_fraction_sky)
    if ctx.pipeline_key in PIPELINE_MODELS:
        cols = pipeline_flag_columns(d, ctx.pipeline_key)
        abund = [c for c in cols if re.search(r"(_h_flags|c_12_13_flags|irfm_teff_flags)$", c)]
        other = [c for c in cols if c not in abund]
        ctx.run("flag_bits", plot_flag_bits, other)
        if abund:
            ctx.run("flag_bits_abundances", plot_flag_bits, abund)
    if hist_labels:
        ctx.run("label_histograms", plot_label_histograms, list(hist_labels))
    if unc_labels:
        ctx.run("uncertainty_vs_snr", plot_uncertainty_vs_snr, list(unc_labels))


def plots_aspcap(d, ctx):
    ctx.run("kiel", plot_kiel, bounds="apogee")
    ctx.run("kiel_raw", plot_kiel, teff="raw_teff", logg="raw_logg", bounds="apogee")
    ctx.run("kiel_m_h", plot_kiel, bounds="apogee", color="m_h_atm", clim=METALLICITY_CLIM,
            clabel="median m_h_atm")
    ctx.run("alpha_m_vs_m_h", plot_xy, x="m_h_atm", y="alpha_m_atm", xlim=METALLICITY_XLIM,
            ylim=ALPHA_YLIM)
    ctx.run("x_fe_vs_teff_dwarfs", plot_xfe_vs_teff, elements=ASPCAP_ELEMENTS, giants=False)
    ctx.run("x_fe_vs_teff_giants", plot_xfe_vs_teff, elements=ASPCAP_ELEMENTS, giants=True)
    ctx.run("calibrated_minus_raw", plot_aspcap_calibration)
    common_plots(d, ctx,
                 hist_labels=("teff", "logg", "raw_teff", "raw_logg", "m_h_atm", "alpha_m_atm",
                              "fe_h", "mg_h", "v_micro", "v_sini", "rchi2"),
                 unc_labels=("teff", "logg", "m_h_atm"))


def plot_aspcap_calibration(d, ctx, name):
    """teff - raw_teff and logg - raw_logg vs calibrated Teff, dwarfs and giants."""
    if not d.has("teff", "raw_teff", "logg", "raw_logg"):
        return ctx.skip(name, "no raw/calibrated teff/logg")
    teff, logg = d.float("teff"), d.float("logg")
    d_teff = teff - d.float("raw_teff")
    d_logg = logg - d.float("raw_logg")
    good = d.good
    fig, axes = plt.subplots(2, 2, figsize=(12, 8.5), squeeze=False)
    for j, (label, sel) in enumerate((("dwarfs", logg >= DWARF_GIANT_LOGG),
                                      ("giants", logg < DWARF_GIANT_LOGG))):
        for i, (dy, ylab, ylim) in enumerate(((d_teff, "teff − raw_teff [K]", (-600, 600)),
                                              (d_logg, "logg − raw_logg", (-1.0, 1.0)))):
            ax = axes[i, j]
            m = draw_binned(ax, teff, dy, good & sel, bg=sel, xlim=KIEL_BOUNDS["apogee"]["teff"],
                            ylim=ylim, invert_x=True, bins=120)
            ax.axhline(0, color="k", lw=0.5, zorder=4)
            ax.set_xlabel("teff (calibrated)")
            ax.set_ylabel(ylab)
            ax.set_title(f"{label} (logg {'≥' if j == 0 else '<'} {DWARF_GIANT_LOGG})", fontsize=9)
            colorbar(fig, m, ax, None)
    n_same = int((good & np.isfinite(d_teff) & (d_teff == 0) & (d_logg == 0)).sum())
    fig.suptitle(ctx.title(f"calibrated − raw  (good rows with both Δ exactly 0: {n_same:,})"),
                 fontsize=10)
    fig.tight_layout()
    ctx.save(fig, name)


def plots_apogeenet(d, ctx):
    ctx.run("kiel", plot_kiel, bounds="apogee")
    ctx.run("kiel_raw", plot_kiel, teff="raw_teff", logg="raw_logg", bounds="apogee")
    ctx.run("kiel_fe_h", plot_kiel, bounds="apogee", color="fe_h", clim=METALLICITY_CLIM,
            clabel="median fe_h")
    common_plots(d, ctx, hist_labels=("teff", "logg", "fe_h"), unc_labels=("teff", "logg", "fe_h"))


def plots_astronn(d, ctx):
    ctx.run("kiel", plot_kiel, bounds="apogee")
    ctx.run("kiel_raw", plot_kiel, teff="raw_teff", logg="raw_logg", bounds="apogee")
    ctx.run("kiel_fe_h", plot_kiel, bounds="apogee", color="fe_h", clim=METALLICITY_CLIM,
            clabel="median fe_h")
    if d.has("mg_h", "fe_h"):
        ctx.run("mg_fe_vs_fe_h", plot_xy, x="fe_h", y=("[Mg/Fe] = mg_h − fe_h", d.float("mg_h") - d.float("fe_h")),
                xlim=METALLICITY_XLIM, ylim=ALPHA_YLIM)
    ctx.run("x_fe_vs_teff_dwarfs", plot_xfe_vs_teff, elements=ASTRONN_ELEMENTS, giants=False)
    ctx.run("x_fe_vs_teff_giants", plot_xfe_vs_teff, elements=ASTRONN_ELEMENTS, giants=True)
    common_plots(d, ctx, hist_labels=("teff", "logg", "fe_h", "mg_h"), unc_labels=("teff", "logg", "fe_h"))


def plots_astronndist(d, ctx):
    if d.has("dist", "plx", "e_plx"):
        plx, e_plx = d.float("plx"), d.float("e_plx")
        with np.errstate(invalid="ignore", divide="ignore"):
            ok = (plx > 0) & (plx / e_plx > GAIA_HR_MIN_PLX_SNR)
            inv_plx = np.where(ok, 1000.0 / plx, np.nan)
        ctx.run("dist_vs_inverse_parallax", plot_xy, x=("1000 / plx [pc]", inv_plx), y="dist",
                xlim=(10, 2e4), ylim=(10, 2e4), xlog=True, ylog=True, one_to_one=True,
                fg=d.good & ok, ylabel="dist (assumed pc)",
                title=f"astroNN dist vs 1/plx (plx/e_plx > {GAIA_HR_MIN_PLX_SNR:g})")
    common_plots(d, ctx, hist_labels=("dist", "a_k_mag"))


def plots_bossnet(d, ctx):
    ctx.run("kiel", plot_kiel, bounds="boss")
    ctx.run("kiel_raw", plot_kiel, teff="raw_teff", logg="raw_logg", bounds="boss")
    ctx.run("kiel_fe_h", plot_kiel, bounds="boss", color="fe_h", clim=METALLICITY_CLIM,
            clabel="median fe_h")
    if d.has("bn_v_r", "xcsao_v_rad"):
        ctx.run("v_rad_bossnet_vs_xcsao", plot_bossnet_rv)
    common_plots(d, ctx, hist_labels=("teff", "logg", "fe_h", "bn_v_r"),
                 unc_labels=("teff", "logg", "fe_h"))


def plot_bossnet_rv(d, ctx, name):
    bn, xc = d.float("bn_v_r"), d.float("xcsao_v_rad")
    good = d.good
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5))
    m = draw_binned(ax1, xc, bn, good, xlim=(-500, 500), ylim=(-500, 500), bins=150)
    ax1.plot([-500, 500], [-500, 500], "k--", lw=0.7, zorder=4)
    ax1.set_xlabel("xcsao_v_rad [km/s]")
    ax1.set_ylabel("bn_v_r [km/s]")
    colorbar(fig, m, ax1, f"N ({ctx.good_label})")
    diff = bn - xc
    ok = np.isfinite(diff)
    bins = np.linspace(-100, 100, 201)
    ax2.hist(diff[ok], bins=bins, color="0.75", label="all")
    ax2.hist(diff[ok & good], bins=bins, histtype="step", color="C0", label=ctx.good_label)
    ax2.set_yscale("log")
    ax2.set_xlabel("bn_v_r − xcsao_v_rad [km/s]")
    if (ok & good).any():
        med = np.median(diff[ok & good])
        nmad = 1.4826 * np.median(np.abs(diff[ok & good] - med))
        ax2.set_title(f"good: median {med:.2f}, NMAD {nmad:.2f} km/s; |Δ| > 100: "
                      f"{int((ok & good & (np.abs(diff) > 100)).sum()):,}", fontsize=8)
    ax2.legend(fontsize=7)
    fig.suptitle(ctx.title("BossNet vs XCSAO radial velocity"), fontsize=10)
    ctx.save(fig, name)


def lineforest_lines(d):
    return sorted(c[4:] for c in d.colnames if c.startswith("eqw_") and not c.startswith("eqw_percentiles_"))


def plots_lineforest(d, ctx):
    lines = lineforest_lines(d)
    for stat in LINEFOREST_STATISTICS:
        quantities = [(line, f"{stat}_{line}") for line in lines]
        for frame in ("equatorial", "galactic"):
            ctx.run(f"sky_median_{stat}_{frame}", plot_sky_median_grid, quantities=quantities,
                    frame=frame, title=stat)
    if d.has("eqw_h_alpha"):
        hr = gaia_hr(d)
        if hr is not None:
            ctx.run("eqw_h_alpha_vs_bp_rp", plot_xy, x=("BP − RP", hr[0]), y="eqw_h_alpha",
                    xlim=GAIA_HR_XLIM, ylim=(-20, 10),
                    title="Hα equivalent width vs BP − RP (activity sequence)")
    common_plots(d, ctx, hist_labels=("eqw_h_alpha", "detection_stat_h_alpha"))


def plots_mdwarftype(d, ctx):
    ctx.run("gaia_hr_spectral_type", plot_gaia_hr, color="spectral_type", categorical=True,
            title="Gaia HR diagram by spectral_type")
    ctx.run("gaia_hr_sub_type", plot_gaia_hr, color="sub_type", title="Gaia HR diagram by sub_type")
    ctx.run("gaia_hr_rchi2", plot_gaia_hr, color="rchi2", log_color=True, title="Gaia HR diagram by rchi2")
    if d.has_flag_bad:
        ctx.run("gaia_hr_flag_bad_only", plot_gaia_hr, fg=d.bool("flag_bad"),
                title="Gaia HR diagram, colour = flag_bad = True only")
    ctx.run("sub_type_by_spectral_type", plot_sub_type_by_spectral_type)
    common_plots(d, ctx, hist_labels=("sub_type", "rchi2", "continuum"))


def plot_sub_type_by_spectral_type(d, ctx, name):
    if not d.has("spectral_type", "sub_type"):
        return ctx.skip(name, "no spectral_type/sub_type")
    st, sub = d.str("spectral_type"), d.float("sub_type")
    good = d.good
    cats = sorted(set(st.tolist()) - {""}, key=spectral_type_sort_key)
    ncols = 6
    nrows = math.ceil(len(cats) / ncols)
    fig, axes = plt.subplots(nrows, ncols, figsize=(3 * ncols, 2.2 * nrows), squeeze=False,
                             sharex=True)
    bins = np.arange(0, 13.5, 0.5) - 0.25
    for ax, cat in zip(axes.flat, cats):
        sel = st == cat
        ax.hist(sub[sel & np.isfinite(sub)], bins=bins, color="0.75")
        ax.hist(sub[sel & good & np.isfinite(sub)], bins=bins, histtype="step", color="C0")
        ax.set_title(f"{cat}  (N={int(sel.sum()):,}, good {int((sel & good).sum()):,})", fontsize=7)
        ax.tick_params(labelsize=6)
    for ax in axes.flat[len(cats):]:
        ax.set_visible(False)
    for ax in axes[-1]:
        ax.set_xlabel("sub_type", fontsize=7)
    fig.suptitle(ctx.title("sub_type per spectral_type (grey = all, blue = good)"), fontsize=10)
    fig.tight_layout()
    ctx.save(fig, name)


def plots_slam(d, ctx):
    ctx.run("kiel", plot_kiel, bounds="slam")
    ctx.run("kiel_fe_h", plot_kiel, bounds="slam", color="fe_h", clim=METALLICITY_CLIM,
            clabel="median fe_h")
    ctx.run("alpha_fe_vs_fe_h", plot_xy, x="fe_h", y="alpha_fe", xlim=METALLICITY_XLIM,
            ylim=(-0.5, 0.8))
    common_plots(d, ctx, hist_labels=("teff", "logg", "fe_h", "alpha_fe"),
                 unc_labels=("teff", "logg", "fe_h"))


def plots_snowwhite(d, ctx):
    # SnowWhite has a row for every BOSS star but classifies only a few % of them (and fits
    # Teff/logg only for DA), so sky plots colour the classified rows, not all rows.
    ctx.run("kiel", plot_kiel, bounds="wd")
    if d.has("classification"):
        classes = wd_classes(d.str("classification"))
        classified = classes != ""
        note = "(first listed class; uncertain ':' merged)"
        ctx.run("kiel_by_class", plot_kiel_by_class, classes=classes, prob_of=wd_prob_getter(d),
                title=note)
        ctx.run("gaia_hr_by_class", plot_gaia_hr_by_class, classes=classes,
                prob_of=wd_prob_getter(d), title=note)
        ctx.run("class_counts", plot_class_counts, classes=classes)
        for frame in ("equatorial", "galactic"):
            ctx.run(f"sky_{frame}_classified", plot_sky, frame=frame, fg=d.good & classified,
                    fg_label="classified")
    common_plots(d, ctx, hist_labels=("teff", "logg"), unc_labels=("teff", "logg"))


def plot_class_counts(d, ctx, name, *, classes):
    names, counts = np.unique(classes[classes != ""], return_counts=True)
    if names.size == 0:
        return ctx.skip(name, "no classified rows")
    order = np.argsort(-counts)
    fig, ax = plt.subplots(figsize=(7, 0.22 * len(names) + 1.2))
    y = np.arange(len(names))
    ax.barh(y, counts[order], color="C0")
    ax.set_yticks(y)
    ax.set_yticklabels(names[order], fontsize=7)
    ax.invert_yaxis()
    ax.set_xscale("log")
    ax.set_xlabel("N")
    ax.set_title(ctx.title(f"classes (first listed; {int((classes == '').sum()):,} unclassified)"),
                 fontsize=9)
    ctx.save(fig, name)


def find_snowwhite_star_file(summary_dir):
    paths = sorted(glob.glob(os.path.join(summary_dir, "astraAllStarSnowWhite-*.fits*")))
    return paths[0] if paths else None


def plots_corv(d, ctx):
    # Corv has a row for every BOSS visit but fits only white dwarfs (~1% in 0.8.1), so
    # sky plots colour the fitted rows.
    ctx.run("kiel", plot_kiel, bounds="wd")
    if d.has("teff"):
        fitted = d.good & np.isfinite(d.float("teff"))
        for frame in ("equatorial", "galactic"):
            ctx.run(f"sky_{frame}_fitted", plot_sky, frame=frame, fg=fitted, fg_label="with a fit")
    sw_path = find_snowwhite_star_file(ctx.summary_dir)
    if sw_path is None or not d.has("sdss_id"):
        ctx.run("kiel_rchi2", plot_kiel, bounds="wd", color="rchi2", clabel="median rchi2")
        ctx.skip("kiel_by_class", "no astraAllStarSnowWhite file to take classes from")
    else:
        ctx.run("kiel_by_class", plot_corv_by_class, sw_path)
    common_plots(d, ctx, hist_labels=("teff", "logg", "v_rad", "rchi2"),
                 unc_labels=("teff", "logg", "v_rad"))


def plot_corv_by_class(d, ctx, name, sw_path):
    """Corv has no classes of its own: take them from SnowWhite (star) via sdss_id."""
    with fitsio.FITS(sw_path) as f:
        hdu = next(h for h in f[1:] if h.get_nrows() > 0)
        sw = HDUData(hdu)
        sw_id = sw.float("sdss_id").astype(np.int64)
        order = np.argsort(sw_id)
        ids = d.float("sdss_id").astype(np.int64)
        pos = np.clip(np.searchsorted(sw_id[order], ids), 0, len(order) - 1)
        index = np.where(sw_id[order][pos] == ids, order[pos], -1)
        sw_classes = wd_classes(sw.str("classification"))
        classes = np.where(index >= 0, sw_classes[np.maximum(index, 0)], "")
        prob = wd_prob_getter(sw, nrows=d.nrows, index=index)
        plot_kiel_by_class(d, ctx, name, classes=classes, prob_of=prob,
                           title=f"(classes from {os.path.basename(sw_path)}, matched on sdss_id: "
                                 f"{int((index >= 0).sum()):,}/{d.nrows:,})")


def plots_mwm(d, ctx):
    ctx.run("sky_equatorial", plot_sky, frame="equatorial")
    ctx.run("sky_galactic", plot_sky, frame="galactic")


PRODUCT_PLOTS = {
    "aspcap": plots_aspcap,
    "apogeenet": plots_apogeenet,
    "astronn": plots_astronn,
    "astronndist": plots_astronndist,
    "bossnet": plots_bossnet,
    "lineforest": plots_lineforest,
    "mdwarftype": plots_mdwarftype,
    "slam": plots_slam,
    "snowwhite": plots_snowwhite,
    "corv": plots_corv,
    "mwm": plots_mwm,
}

FILENAME_PATTERN = re.compile(r"^(astraAll(?:Star|Visit)|mwmAll(?:Star|Visit)|mwmTargets)(.*?)-(\d[\w.\-]*)$")


def parse_product(stem):
    """'astraAllStarASPCAP-1.0.1' -> ('aspcap', 'Star', '1.0.1'); unknown -> (None, None, None)."""
    m = FILENAME_PATTERN.match(stem)
    if not m:
        return None, None, None
    prefix, pipeline, version = m.groups()
    if prefix == "mwmTargets":
        return None, None, version
    if prefix.startswith("mwm"):
        return "mwm", prefix[len("mwmAll"):], version
    return pipeline.lower(), prefix[len("astraAll"):], version


# ----------------------------------------------------------------------------------------
# File handling and driver
# ----------------------------------------------------------------------------------------

def file_stem(path):
    base = os.path.basename(path)
    for ext in (".fits.gz", ".fits"):
        if base.endswith(ext):
            return base[: -len(ext)]
    return base


def default_scratch_dir():
    for cand in (os.environ.get("TMPDIR"), f"/scratch/local/{os.environ.get('USER', 'astra')}"):
        if cand:
            try:
                os.makedirs(cand, exist_ok=True)
                return os.path.join(cand, "astra_summary_plots")
            except OSError:
                continue
    import tempfile
    return os.path.join(tempfile.gettempdir(), "astra_summary_plots")


def uncompressed_copy(path, scratch_dir):
    """Path to an uncompressed copy of ``path`` and whether we created it."""
    if not path.endswith(".gz"):
        return path, False
    os.makedirs(scratch_dir, exist_ok=True)
    dest = os.path.join(scratch_dir, os.path.basename(path)[:-3])
    if os.path.exists(dest) and os.path.getmtime(dest) >= os.path.getmtime(path):
        log(f"  using existing uncompressed copy {dest}")
        return dest, False
    tmp = dest + ".part"
    log(f"  decompressing to {dest}")
    t0 = time.time()
    if shutil.which("pigz"):
        with open(tmp, "wb") as out:
            subprocess.run(["pigz", "-dc", path], stdout=out, check=True)
    else:
        import gzip
        with gzip.open(path, "rb") as fin, open(tmp, "wb") as out:
            shutil.copyfileobj(fin, out, length=64 * 1024 * 1024)
    os.replace(tmp, dest)
    log(f"  decompressed in {time.time() - t0:.0f} s ({os.path.getsize(dest) / 1e9:.1f} GB)")
    return dest, True


def process_file(path, args):
    stem = file_stem(path)
    key, kind, _ = parse_product(stem)
    if key is None or key not in PRODUCT_PLOTS:
        log(f"{stem}: no plots defined, skipping")
        return stem, None
    log(f"{stem}: start")
    local, created = uncompressed_copy(path, args.scratch_dir)
    summary = {}
    try:
        with fitsio.FITS(local) as f:
            for i in range(1, len(f)):
                hdu = f[i]
                n = hdu.get_nrows()
                label = HDU_LABELS.get(i, f"hdu{i}")
                if n == 0:
                    log(f"  [{label}] empty, skipping")
                    continue
                d = HDUData(hdu, max_rows=args.max_rows)
                log(f"  [{label}] {d.nrows:,} rows")
                outdir = os.path.join(args.save_dir, stem, label)
                ctx = PlotContext(stem, label, outdir, args.summary_dir, key, kind, d, dpi=args.dpi)
                PRODUCT_PLOTS[key](d, ctx)
                summary[label] = (len(ctx.made), ctx.skipped, ctx.failed)
    finally:
        if created and not args.keep_uncompressed:
            os.remove(local)
    log(f"{stem}: done")
    return stem, summary


def find_files(summary_dir, only):
    by_stem = {}
    for p in sorted(glob.glob(os.path.join(summary_dir, "*.fits*"))):
        if not (p.endswith(".fits") or p.endswith(".fits.gz")):
            continue
        stem = file_stem(p)
        # Prefer an uncompressed copy if both exist (no decompression needed).
        if stem not in by_stem or p.endswith(".fits"):
            by_stem[stem] = p
    paths = list(by_stem.values())
    if only:
        paths = [p for p in paths if any(o.lower() in file_stem(p).lower() for o in only)]
    # Biggest first, so the long ones start early when running in parallel.
    return sorted(paths, key=os.path.getsize, reverse=True)


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--summary-dir", default=SUMMARY_DIR, help="Directory with the summary FITS files.")
    p.add_argument("--save-dir", default=PLOTS_DIR, help="Root output directory for plots.")
    p.add_argument("--only", action="append", default=[],
                   help="Only files whose name contains this (case-insensitive). Repeatable.")
    p.add_argument("--processes", type=int, default=1, help="Files to process in parallel.")
    p.add_argument("--scratch-dir", default=default_scratch_dir(),
                   help="Where gzipped files are decompressed to.")
    p.add_argument("--keep-uncompressed", action="store_true",
                   help="Keep decompressed copies in --scratch-dir (reused on the next run).")
    p.add_argument("--max-rows", type=int, default=None, help="Only read the first N rows (testing).")
    p.add_argument("--dpi", type=int, default=DPI)
    return p.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    paths = find_files(args.summary_dir, args.only)
    log(f"{len(paths)} files in {args.summary_dir}; plots -> {args.save_dir}")
    if not paths:
        return 1
    if args.processes > 1:
        with multiprocessing.get_context("spawn").Pool(args.processes) as pool:
            results = pool.starmap(_process_safely, [(p, args) for p in paths])
    else:
        results = [_process_safely(p, args) for p in paths]

    print("\n" + "=" * 70)
    n_fail = 0
    for stem, summary in results:
        if summary is None:
            print(f"{stem}: skipped")
            continue
        if isinstance(summary, str):
            print(f"{stem}: ERROR {summary}")
            n_fail += 1
            continue
        for label, (n_made, skipped, failed) in summary.items():
            print(f"{stem} [{label}]: {n_made} plots, {len(skipped)} skipped, {len(failed)} failed")
            for name, why in skipped:
                print(f"    skipped {name}: {why}")
            for name, why in failed:
                print(f"    FAILED  {name}: {why}")
            n_fail += len(failed)
    return 1 if n_fail else 0


def _process_safely(path, args):
    try:
        return process_file(path, args)
    except Exception as exc:  # noqa: BLE001
        traceback.print_exc()
        return file_stem(path), repr(exc)


if __name__ == "__main__":
    sys.exit(main())
