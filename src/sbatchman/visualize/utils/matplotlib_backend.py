"""Server-side Matplotlib/Seaborn renderer for the visualization builder.

It consumes the same data, configuration, and trace dictionaries as the
Plotly renderer, then returns browser-ready PNG and SVG images.
"""
from __future__ import annotations

import base64
from io import BytesIO
import math

from . import styles
from .plots import format_value_label

_MPL_MODULES = None


def _modules():
    global _MPL_MODULES
    if _MPL_MODULES is not None:
        return _MPL_MODULES
    try:
        import matplotlib
        matplotlib.use("Agg", force=True)
        import matplotlib.pyplot as plt
        from matplotlib.lines import Line2D
        import numpy as np
        import seaborn as sns
    except ImportError as exc:
        raise RuntimeError("Matplotlib rendering requires the optional dependencies. Install them with: pip install 'sbatchman[visualization]'") from exc
    _MPL_MODULES = (plt, Line2D, np, sns)
    return _MPL_MODULES


def _scale(ax, axis, value):
    if value == "log2":
        getattr(ax, f"set_{axis}scale")("log", base=2)
    elif value == "log":
        getattr(ax, f"set_{axis}scale")("log")
    elif value in ("linear", "symlog", "logit"):
        getattr(ax, f"set_{axis}scale")(value)


def _limit(ax, axis, config, prefix=None):
    prefix = prefix or axis
    low, high = config.get(f"{prefix}_min"), config.get(f"{prefix}_max")
    if low not in (None, "") or high not in (None, ""):
        old = getattr(ax, f"get_{axis}lim")()
        try:
            getattr(ax, f"set_{axis}lim")(
                float(low) if low not in (None, "") else old[0],
                float(high) if high not in (None, "") else old[1],
            )
        except (TypeError, ValueError):
            pass
    if config.get(f"{prefix}_reversed"):
        getattr(ax, f"invert_{axis}axis")()


_MARKERS = {"circle": "o", "square": "s", "diamond": "D", "cross": "+", "x": "x",
            "triangle-up": "^", "triangle-down": "v", "star": "*", "pentagon": "p", "hexagon": "h"}
_DASHES = {"solid": "-", "dash": "--", "dot": ":", "dashdot": "-.", "longdash": (0, (8, 3)),
           "longdashdot": (0, (8, 3, 2, 3))}


def _font_family(style):
    from matplotlib import font_manager

    installed = {font.name.casefold(): font.name for font in font_manager.fontManager.ttflist}
    requested = [part.strip().strip("'\"") for part in str(style.get("font_family", "DejaVu Serif")).split(",")]
    for family in requested:
        if family.casefold() in installed:
            return installed[family.casefold()]
        generic = {"serif": "DejaVu Serif", "sans-serif": "DejaVu Sans", "sans": "DejaVu Sans",
                   "monospace": "DejaVu Sans Mono"}.get(family.casefold())
        if generic and generic.casefold() in installed:
            return installed[generic.casefold()]
    # DejaVu ships with Matplotlib and is a stable fallback for headless servers.
    return installed.get("dejavu serif", "DejaVu Serif")


def _errorbar_kwargs(trace):
    err = trace.get("error_y") or {}
    if not err.get("visible"):
        return {}
    array = err.get("array")
    if array is None:
        return {}
    # Matplotlib adds error sizes to the data values internally. Treat a
    # missing error as zero so one incomplete row does not fail the plot.
    array = [0 if value is None else value for value in array]
    if err.get("symmetric") is False:
        arrayminus = err.get("arrayminus", [])
        arrayminus = [0 if value is None else value for value in arrayminus]
        return {"yerr": [arrayminus, array], "capsize": 2}
    return {"yerr": array, "capsize": 2}


def _has_errorbars(trace, config):
    return config.get("error_style") != "band" and bool((trace.get("error_y") or {}).get("visible"))


def _heatmap_axis(values, np, categorical=False):
    """Return cell edges, tick positions, and labels for a heatmap axis.

    Numeric coordinates use their real spacing. Text categories keep evenly
    spaced cells with the category names as tick labels.
    """
    labels = [str(value) for value in values]
    if categorical:
        centers = None
    else:
        try:
            centers = np.asarray(values, dtype=float)
        except (TypeError, ValueError):
            centers = None
    if centers is not None and centers.size and np.isfinite(centers).all():
        if centers.size == 1:
            half_width = max(abs(centers[0]) * 0.05, 0.5)
            edges = np.array([centers[0] - half_width, centers[0] + half_width])
        else:
            midpoints = (centers[:-1] + centers[1:]) / 2
            edges = np.concatenate(([centers[0] - (midpoints[0] - centers[0])],
                                    midpoints,
                                    [centers[-1] + (centers[-1] - midpoints[-1])]))
        return edges, centers, labels, None

    centers = np.arange(len(values), dtype=float)
    edges = np.arange(len(values) + 1, dtype=float) - 0.5
    return edges, centers, labels, {float(index): value for index, value in enumerate(values)}


def _set_bar_categories(ax, bar_traces):
    """Store the x categories shared by all bar traces of one axes: numeric
    values sorted ascending, anything else in first-appearance order.
    _style_axes re-applies them as tick labels, since set_xscale() resets the
    tick formatter, and a custom tick formatter maps positions back through
    them to the real x value."""
    if not bar_traces:
        return
    values = list(dict.fromkeys(v for t in bar_traces for v in (t.get("x") or [])))
    if all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in values):
        values.sort()
    ax._sbatchman_bar_x = values
    ax._sbatchman_category_tick_values = {
        **getattr(ax, "_sbatchman_category_tick_values", {}),
        "x": dict(enumerate(values)),
    }


def _prepare_bar_groups(ax, bar_traces, config):
    """Set group offsets and cumulative bases for grouped stacked bars."""
    if config.get("barmode") not in ("grouped_stack", "stack"):
        ax._sbatchman_bar_group_slots = {}
        ax._sbatchman_bar_bottoms = {}
        return
    keys = list(dict.fromkeys(
        tuple(trace.get("_bar_group_key") or ()) if config.get("barmode") == "grouped_stack" else ()
        for trace in bar_traces
    ))
    ax._sbatchman_bar_group_slots = {key: i for i, key in enumerate(keys)}
    ax._sbatchman_bar_group_count = max(1, len(keys))
    ax._sbatchman_bar_bottoms = {}


def _value_label_style(style):
    return {"fontsize": float(style.get("value_label_size") or style.get("tick_size", 10)),
            "color": "0.25"}


def _remember_value_labels(axis, labels):
    """Labels drawn above or below the data: _fit_value_labels makes room for them."""
    axis._sbatchman_value_labels = getattr(axis, "_sbatchman_value_labels", []) + labels


def _label_points(axis, trace, config, style, x, y, offset):
    """Write trace['text'] above each point, clear of its upper error bar."""
    err = (trace.get("error_y") or {}).get("array") if _has_errorbars(trace, config) else None
    x_values = axis.convert_xunits(x or [])
    labels = []
    for i, (xv, yv, text) in enumerate(zip(x_values, y or [], trace.get("text") or [])):
        if not text or yv is None or not math.isfinite(yv):
            continue
        top = yv + ((err[i] or 0) if err and i < len(err) else 0)
        labels.append(axis.annotate(text, (xv, top), textcoords="offset points", xytext=(0, offset),
                                    ha="center", va="bottom", **_value_label_style(style)))
    _remember_value_labels(axis, labels)


def _label_bars(axis, style, bars, texts, err=None):
    """Write texts past the end of each bar (below a negative one), clear of
    its upper error bar."""
    labels = []
    for i, (bar, text) in enumerate(zip(bars, texts)):
        height = bar.get_height()
        if not text or not math.isfinite(height):
            continue
        below = height < 0
        end = height + ((err[i] or 0) if err and i < len(err) and not below else 0)
        labels.append(axis.annotate(text, (bar.get_x() + bar.get_width() / 2, end),
                                    textcoords="offset points", xytext=(0, -3 if below else 3),
                                    ha="center", va="top" if below else "bottom",
                                    **_value_label_style(style)))
    _remember_value_labels(axis, labels)


def _label_boxes(ax, axis, trace, style):
    """Write trace['text'] above each box's highest point, clear of an outlier
    marker there; trace['_box_x'] holds the box categories."""
    import matplotlib
    slots = {v: i for i, v in enumerate(getattr(ax, "_sbatchman_bar_x", None) or [])}
    offset = matplotlib.rcParams["boxplot.flierprops.markersize"] / 2 + 2
    labels = []
    for xv, top, text in zip(trace.get("_box_x") or [], trace.get("y") or [], trace.get("text") or []):
        if not text or top is None or not math.isfinite(top) or xv not in slots:
            continue
        labels.append(axis.annotate(text, (slots[xv], top), textcoords="offset points",
                                    xytext=(0, offset), ha="center", va="bottom",
                                    **_value_label_style(style)))
    _remember_value_labels(axis, labels)


def _contrasting_text_color(rgb):
    """Black or white, whichever has the higher WCAG 2 contrast ratio against
    the sRGB color rgb (components 0..1)."""
    linear = [c / 12.92 if c <= .04045 else ((c + .055) / 1.055) ** 2.4 for c in rgb]
    luminance = .2126 * linear[0] + .7152 * linear[1] + .0722 * linear[2]
    on_white = 1.05 / (luminance + .05)   # (L_light + 0.05) / (L_dark + 0.05), white L = 1
    on_black = (luminance + .05) / .05    # black L = 0
    return "white" if on_white > on_black else "black"


def _label_cells(axis, trace, style, mesh, values, x_centers, y_centers):
    """Write trace['text'] in the middle of each heatmap cell, in the text color
    with the higher contrast against the cell."""
    np = _modules()[2]
    axis._sbatchman_cell_labels = True   # _style_axes leaves the grid off: it would cross the numbers
    for row, texts in enumerate(trace.get("text") or []):
        for column, text in enumerate(texts):
            if not text or np.ma.is_masked(values[row, column]):
                continue
            color = _contrasting_text_color(mesh.cmap(mesh.norm(values[row, column]))[:3])
            axis.text(x_centers[column], y_centers[row], text, ha="center", va="center",
                      fontsize=_value_label_style(style)["fontsize"], color=color)


def _fit_value_labels(fig, axes):
    """Grow each axis's y range until its value labels lie inside it. axes is a
    list of (axis, config, prefix) with prefix 'y' or 'y2'; a bound the user
    set (y_min / y_max) is left alone."""
    pending = [(axis, config, prefix) for axis, config, prefix in axes
               if axis is not None and getattr(axis, "_sbatchman_value_labels", None)
               and not config.get(f"{prefix}_reversed")]
    pad = 4   # pixels between a label and the edge of the axes
    for _ in range(4):   # each step rescales the axis, which moves the labels again
        if not pending:
            return
        fig.canvas.draw()
        moved = False
        for axis, config, prefix in pending:
            boxes = [label.get_window_extent() for label in axis._sbatchman_value_labels]
            to_data = axis.transData.inverted()
            low, high = axis.get_ylim()
            over = max(box.y1 for box in boxes) + pad - axis.bbox.y1
            under = axis.bbox.y0 - (min(box.y0 for box in boxes) - pad)
            if over > 0 and config.get(f"{prefix}_max") in (None, ""):
                high = to_data.transform((axis.bbox.x0, axis.bbox.y1 + over))[1]
                moved = True
            if under > 0 and config.get(f"{prefix}_min") in (None, ""):
                low = to_data.transform((axis.bbox.x0, axis.bbox.y0 - under))[1]
                moved = True
            axis.set_ylim(low, high)
        if not moved:
            return


def _draw_trace(ax, right_ax, trace, config, style, color, bar_index=0, bar_count=1):
    """Draw one Plotly-compatible trace; return its legend handle and label."""
    plt, Line2D, np, sns = _modules()
    kind = trace.get("type", "scatter")
    name = str(trace.get("name", ""))
    is_band_helper = name.endswith(" (band)")
    if trace.get("showlegend") is False or (is_band_helper and trace.get("hoverinfo") == "skip"):
        show_legend = False
    else:
        show_legend = True
    y2 = config.get("y2") or []
    y2 = {y2} if isinstance(y2, str) else set(y2)
    axis = right_ax if trace.get("yaxis") == "y2" or trace.get("_ycol") in y2 else ax
    if trace.get("_box_value_labels"):
        _label_boxes(ax, axis, trace, style)
        return None
    x, y = trace.get("x"), trace.get("y")
    numeric_y = [np.nan if value is None else value for value in (y or [])]
    line = trace.get("line") or {}
    marker = trace.get("marker") or {}
    lw = float(style.get("line_width", line.get("width", 1.5)))
    ms = float(config.get("legend_marker_size") or style.get("marker_size", 5))
    marker_value = marker.get("symbol", "o")
    marker_values = marker_value if isinstance(marker_value, list) else None
    if marker_values:
        marker_value = marker_values[0]
    marker_value = _MARKERS.get(marker_value, marker_value)
    color = color or line.get("color") or marker.get("color")
    handle = None

    # Plotly represents a filled band as a lower boundary followed by an
    # upper boundary with fill='tonexty'. Consume that pair directly here;
    # the helper traces intentionally do not appear in the legend.
    if is_band_helper:
        if trace.get("fill") == "tonexty":
            lower = getattr(axis, "_sbatchman_band_lower", None)
            if lower is not None:
                from matplotlib.colors import to_rgba
                _, lower_y = lower
                lower_y = np.asarray([np.nan if value is None else value for value in lower_y], dtype=float)
                upper_y = np.asarray([np.nan if value is None else value for value in (y or [])], dtype=float)
                axis.xaxis.update_units(x or [])
                x_values = axis.convert_xunits(x or [])
                band_color = color if style.get("recolor", True) else trace.get("fillcolor") or color
                try: band_color = to_rgba(band_color, alpha=.2 if style.get("recolor", True) else None)
                except (TypeError, ValueError): band_color = to_rgba(color, alpha=.2)
                axis.fill_between(x_values, lower_y, upper_y,
                                  color=band_color, linewidth=0,
                                  interpolate=True, zorder=1)
            axis._sbatchman_band_lower = None
        else:
            lower_y = [np.nan if value is None else value for value in (y or [])]
            axis._sbatchman_band_lower = (x or [], lower_y)
        return None

    if kind == "scatter":
        mode = trace.get("mode", "markers")
        if "lines" in mode:
            linestyle = _DASHES.get(line.get("dash", "solid"), "-")
            if _has_errorbars(trace, config) and not marker_values:
                artist = axis.errorbar(x or [], numeric_y, color=color, linewidth=lw, linestyle=linestyle,
                                       marker=marker_value if "markers" in mode and not marker_values else None,
                                       markersize=ms, label=name, **_errorbar_kwargs(trace))
                handle = artist.lines[0]
            else:
                line_handle, = axis.plot(x or [], y or [], color=color, linewidth=lw,
                                         linestyle=linestyle,
                                         marker=marker_value if "markers" in mode and not marker_values else None,
                                         markersize=ms, label=name)
                handle = line_handle
            if marker_values and "markers" in mode:
                for marker_name in dict.fromkeys(marker_values):
                    indexes = [i for i, value in enumerate(marker_values) if value == marker_name]
                    axis.scatter([x[i] for i in indexes], [y[i] for i in indexes],
                                 marker=_MARKERS.get(marker_name, marker_name), color=color,
                                 s=ms ** 2, label="_nolegend_")
                if _has_errorbars(trace, config):
                    # Error bars are rendered independently when marker
                    # symbols vary from point to point.
                    axis.errorbar(x or [], numeric_y, color=color, fmt="none", label="_nolegend_",
                                  **_errorbar_kwargs(trace))
        else:
            if marker_values:
                collections = []
                for marker_name in dict.fromkeys(marker_values):
                    indexes = [i for i, value in enumerate(marker_values) if value == marker_name]
                    collections.append(axis.scatter([x[i] for i in indexes], [y[i] for i in indexes],
                                                     marker=_MARKERS.get(marker_name, marker_name), color=color,
                                                     s=ms ** 2, label=name if not collections else "_nolegend_"))
                handle = collections[0] if collections else None
                if _has_errorbars(trace, config):
                    axis.errorbar(x or [], numeric_y, color=color, fmt="none", label="_nolegend_",
                                  **_errorbar_kwargs(trace))
            else:
                artist = axis.errorbar(x or [], numeric_y, color=color, linestyle="none",
                                       marker=marker_value, markersize=ms, label=name,
                                       **(_errorbar_kwargs(trace) if _has_errorbars(trace, config) else {}))
                handle = artist.lines[0]
        if "text" in mode:
            _label_points(axis, trace, config, style, x, y, ms / 2 + 2)
    elif kind == "bar":
        # Each bar goes to the slot of its x value in the axes' shared category
        # list (set by _set_bar_categories), not to its row index: traces can
        # list their x values in different orders or have different subsets.
        if getattr(ax, "_sbatchman_bar_x", None) is None:
            _set_bar_categories(ax, [trace])
        slot = {v: i for i, v in enumerate(ax._sbatchman_bar_x)}
        grouped_stack = config.get("barmode") == "grouped_stack"
        stacked = config.get("barmode") in ("stack", "grouped_stack")
        group_key = tuple(trace.get("_bar_group_key") or ()) if grouped_stack else ()
        group_slots = getattr(ax, "_sbatchman_bar_group_slots", {(): 0})
        group_count = getattr(ax, "_sbatchman_bar_group_count", 1) if stacked else max(bar_count, 1)
        group_index = group_slots.get(group_key, 0) if stacked else bar_index
        width = .8 / max(group_count, 1)
        xx = np.array([slot[v] for v in (x or [])], dtype=float)
        xx = xx - .4 + width / 2 + group_index * width
        bottoms = None
        if stacked:
            bases = getattr(ax, "_sbatchman_bar_bottoms", {})
            bottoms = []
            for xv, value in zip(x or [], numeric_y):
                if not np.isfinite(value):
                    bottoms.append(0.0)
                    continue
                sign = -1 if value < 0 else 1
                key = (group_key, xv, sign)
                bottom = bases.get(key, 0.0)
                bottoms.append(bottom)
                bases[key] = bottom + value
            ax._sbatchman_bar_bottoms = bases
        bars = axis.bar(xx, numeric_y, width=width, bottom=bottoms, color=color, label=name,
                        **_errorbar_kwargs(trace))
        categories = ax._sbatchman_bar_x
        axis.set_xticks(np.arange(len(categories)), [str(v) for v in categories])
        handle = bars[0] if len(bars) else None
        if trace.get("text"):
            err = trace.get("error_y") or {}
            _label_bars(axis, style, bars, trace["text"], err.get("array") if err.get("visible") else None)
    elif kind == "histogram":
        patches = axis.hist(x or [], bins=int(trace.get("nbinsx", 30)), color=color,
                            alpha=.8, label=name)[2]
        handle = patches[0] if len(patches) else None
        if trace.get("texttemplate"):   # value labels on: the count of each bin
            _label_bars(axis, style, patches, [format_value_label(config, int(p.get_height()))
                                               if p.get_height() else "" for p in patches])
    elif kind in ("box", "violin"):
        values = list(y or [])
        categories = list(x or [])
        if categories and len(categories) == len(values):
            # The same category list as the bar plots (numbers sorted as
            # numbers): _style_axes then skips set_xscale(), which would reset
            # the tick labels, and re-applies them.
            if getattr(ax, "_sbatchman_bar_x", None) is None:
                _set_bar_categories(ax, [trace])
            levels = ax._sbatchman_bar_x
            grouped = [[value for value, category in zip(values, categories) if category == level]
                       for level in levels]
        else:
            grouped, levels = [values], [name]
            ax._sbatchman_bar_x = levels
        positions = list(range(len(levels)))   # the slots of the categories, as for bars
        if kind == "box":
            # No labels= / tick_labels= here: the keyword was renamed in
            # matplotlib 3.9 and the old one removed in 3.11. set_xticks works on all.
            artists = axis.boxplot(grouped, positions=positions, patch_artist=True)
            for patch in artists["boxes"]:
                patch.set_facecolor(color); patch.set_alpha(.65)
            handle = artists["boxes"][0] if artists["boxes"] else None
        else:
            artists = axis.violinplot(grouped, positions=positions, showmeans=True)
            for body in artists["bodies"]:
                body.set_facecolor(color); body.set_alpha(.65)
            handle = artists["bodies"][0] if artists["bodies"] else None
        axis.set_xticks(positions, [str(v) for v in levels])
    elif kind == "heatmap":
        # Heatmap gaps arrive as None from SQL NULL/NA values. Convert to a
        # numeric masked array so Matplotlib leaves those cells blank instead
        # of receiving an object-dtype matrix.
        values = np.asarray(trace.get("z", []), dtype=float)
        masked_values = np.ma.masked_invalid(values)
        x_edges, x_ticks, x_labels, x_categories = _heatmap_axis(
            trace.get("x", []), np, config.get("x_scale") == "category")
        y_edges, y_ticks, y_labels, y_categories = _heatmap_axis(
            trace.get("y", []), np, config.get("y_scale") == "category")
        axis._sbatchman_category_tick_values = {
            **({"x": x_categories} if x_categories is not None else {}),
            **({"y": y_categories} if y_categories is not None else {}),
        }
        if masked_values.count():
            mesh = axis.pcolormesh(x_edges, y_edges, masked_values, shading="flat", cmap="viridis")
            colorbar = axis.figure.colorbar(mesh, ax=axis)
            z_label = str(trace.get("colorbar", {}).get("title", {}).get("text") or "").strip()
            if z_label:
                colorbar.set_label(z_label)
            if trace.get("text"):
                _label_cells(axis, trace, style, mesh, masked_values, x_ticks, y_ticks)
        axis.set_xticks(x_ticks, x_labels)
        axis.set_yticks(y_ticks, y_labels)
    elif kind == "pie":
        wedges, _ = axis.pie(trace.get("values", []), labels=trace.get("labels", []),
                             colors=style.get("palette", styles.OKABE_ITO),
                             wedgeprops={"width": 1 - float(trace.get("hole", 0))})
        handle = wedges[0] if wedges else None
    else:
        raise ValueError(f"Matplotlib backend does not support trace type '{kind}'.")
    return (handle, name) if show_legend and handle is not None and name else None


def _axis_label(config, axis):
    if config.get(f"{axis}_label_hidden"):
        return ""
    if config.get(f"{axis}_label"):
        return config[f"{axis}_label"]
    if axis == "x":
        return config.get("x", "")
    y = config.get("y") or []
    y = [y] if isinstance(y, str) else list(y)
    y2 = config.get("y2") or []
    y2 = {y2} if isinstance(y2, str) else set(y2)
    return ", ".join(col for col in y if col not in y2)


def _style_axes(ax, right_ax, config, style, title=""):
    plt, Line2D, np, sns = _modules()
    font = _font_family(style)
    ax.set_title(title or config.get("title", ""), fontsize=style.get("title_size", 14), fontfamily=font)
    ax.set_xlabel(_axis_label(config, "x"), fontsize=style.get("label_size", 12), fontfamily=font)
    ax.set_ylabel(_axis_label(config, "y"), fontsize=style.get("label_size", 12), fontfamily=font)
    bar_x = getattr(ax, "_sbatchman_bar_x", None)
    if bar_x is None:
        # Bar x positions are category indices: a log scale on them is meaningless.
        _scale(ax, "x", config.get("x_scale", "linear"))
    _scale(ax, "y", config.get("y_scale", "linear"))
    from matplotlib.category import UnitData
    x_categories = config.get("x_category_order") or []
    if x_categories and getattr(ax, "_sbatchman_bar_x", None) is None and all(isinstance(v, str) for v in x_categories):
        ax.xaxis.set_units(UnitData(x_categories))
        ax.set_xticks(range(len(x_categories)), x_categories)
    y_categories = config.get("y_category_order") or []
    if y_categories and all(isinstance(v, str) for v in y_categories):
        ax.yaxis.set_units(UnitData(y_categories))
        y_labels = config.get("y_category_ticktext") or y_categories
        ax.set_yticks(range(len(y_categories)), y_labels)
    if right_ax:
        y2_cols = config.get("y2") or []
        y2_cols = [y2_cols] if isinstance(y2_cols, str) else y2_cols
        right_ax.set_ylabel(config.get("y2_label") or ", ".join(y2_cols),
                            fontsize=style.get("label_size", 12), fontfamily=font)
        _scale(right_ax, "y", config.get("y2_scale", "linear"))
        _limit(right_ax, "y", config, "y2")
        y_cols = config.get("y") or []
        y_cols = [y_cols] if isinstance(y_cols, str) else list(y_cols)
        y2_cols = config.get("y2") or []
        y2_cols = {y2_cols} if isinstance(y2_cols, str) else set(y2_cols)
        if y_cols and all(col in y2_cols for col in y_cols):
            ax.set_ylabel("")
            ax.tick_params(axis="y", left=False, labelleft=False)
            ax.spines["left"].set_visible(False)
    _limit(ax, "x", config); _limit(ax, "y", config)
    angle = config.get("_mpl_x_tick_angle", style.get("tick_angle"))
    if angle not in (None, ""):
        ax.tick_params(axis="x", labelrotation=float(angle))
    y_angle = config.get("_mpl_y_tick_angle")
    if y_angle not in (None, ""):
        ax.tick_params(axis="y", labelrotation=float(y_angle))
    direction = {"outside": "out", "inside": "in"}.get(style.get("tick_dir"), style.get("tick_dir", "out"))
    ax.tick_params(axis="both", labelsize=style.get("tick_size", 10), direction=direction)
    if style.get("grid", True) and not getattr(ax, "_sbatchman_cell_labels", False):
        ax.grid(True, color=style.get("grid_color", "#e6e6e6"), linewidth=.7)
    else:
        ax.grid(False)   # with line properties, matplotlib would turn the grid back on
    if style.get("mirror", True):
        ax.spines["top"].set_visible(True); ax.spines["right"].set_visible(True)
        if right_ax:
            ax.spines["right"].set_visible(False)
    if config.get("x_tickformat") and not config.get("x_category_order"):
        from matplotlib.ticker import FormatStrFormatter
        from matplotlib.dates import DateFormatter
        fmt = str(config["x_tickformat"])
        if fmt.endswith("f") and fmt.startswith("."):
            ax.xaxis.set_major_formatter(FormatStrFormatter("%" + fmt))
        elif fmt.startswith("%"):
            ax.xaxis.set_major_formatter(DateFormatter(fmt))
    if config.get("y_tickformat") and not config.get("y_category_order"):
        from matplotlib.ticker import FormatStrFormatter
        from matplotlib.dates import DateFormatter
        fmt = str(config["y_tickformat"])
        if fmt.endswith("f") and fmt.startswith("."):
            ax.yaxis.set_major_formatter(FormatStrFormatter("%" + fmt))
        elif fmt.startswith("%"):
            ax.yaxis.set_major_formatter(DateFormatter(fmt))
    tick_formatter_source = config.get("tick_formatter", "")
    if isinstance(tick_formatter_source, str) and tick_formatter_source.strip():
        from matplotlib.ticker import FuncFormatter
        from .core import call_tick_formatter, load_tick_formatter
        formatter = load_tick_formatter(tick_formatter_source)
        category_values = getattr(ax, "_sbatchman_category_tick_values", {})

        def format_axis_tick(value, axis_name, index):
            mapping = category_values.get(axis_name)
            if mapping:
                index = round(value)
                if abs(value - index) < 1e-8 and index in mapping:
                    value = mapping[index]
            return str(call_tick_formatter(formatter, value, axis_name, index))

        ax.xaxis.set_major_formatter(FuncFormatter(
            lambda value, position: format_axis_tick(value, "x", int(position))))
        ax.yaxis.set_major_formatter(FuncFormatter(
            lambda value, position: format_axis_tick(value, "y", int(position))))
    if bar_x is not None:
        if isinstance(tick_formatter_source, str) and tick_formatter_source.strip():
            # The custom formatter maps each position to its category value.
            ax.set_xticks(np.arange(len(bar_x)))
        else:
            x_fmt = str(config.get("x_tickformat") or "")

            def bar_label(value):
                if isinstance(value, float) and x_fmt.startswith(".") and x_fmt.endswith("f"):
                    return ("%" + x_fmt) % value
                if isinstance(value, float) and value.is_integer():
                    return str(int(value))
                return str(value)

            ax.set_xticks(np.arange(len(bar_x)), [bar_label(v) for v in bar_x])
    for axis in ("x", "y"):
        vals = config.get(f"_mpl_{axis}_tickvals")
        labels = config.get(f"_mpl_{axis}_ticktext")
        if vals is not None:
            getattr(ax, f"set_{axis}ticks")(vals, labels=labels if labels is not None else None)
        if f"_mpl_{axis}_grid" in config:
            getattr(ax, f"{axis}axis").grid(config[f"_mpl_{axis}_grid"])


def _legend(ax, handles, config, style):
    if not handles or config.get("show_legend", True) is False:
        return
    orientation = config.get("legend_orientation") or style.get("legend_orientation", "auto")
    position = config.get("legend_position", "right")
    horizontal = orientation == "horizontal" or (orientation == "auto" and position in ("top", "bottom"))
    if horizontal and position == "right":
        position = "top"
    loc = {"top": "upper center", "bottom": "lower center", "inside-top-right": "upper right",
           "inside-top-left": "upper left", "inside-bottom-right": "lower right",
           "inside-bottom-left": "lower left"}.get(position, "center left" if not horizontal else "upper center")
    ncols = int(config.get("legend_columns") or style.get("legend_columns") or 0)
    nrows = int(config.get("legend_rows") or style.get("legend_rows") or 0)
    if not ncols and nrows:
        ncols = max(1, math.ceil(len(handles) / nrows))
    if not ncols:
        ncols = len(handles) if horizontal else 1
    kwargs = {"handles": [h for h, _ in handles], "labels": [n for _, n in handles],
              "title": config.get("legend_title") or None, "fontsize": style.get("legend_size", 10),
              "ncol": ncols, "frameon": position.startswith("inside")}
    if position == "right":
        kwargs["loc"] = "center left"; kwargs["bbox_to_anchor"] = (1.02, .5)
    elif position == "top":
        kwargs["loc"] = "lower center"; kwargs["bbox_to_anchor"] = (.5, 1.02)
    elif position == "bottom":
        kwargs["loc"] = "upper center"; kwargs["bbox_to_anchor"] = (.5, -.18)
    else:
        kwargs["loc"] = loc
    ax.legend(**kwargs)


def _encode_figure(fig, dpi):
    png, svg, pdf = BytesIO(), BytesIO(), BytesIO()
    fig.savefig(png, format="png", dpi=dpi, bbox_inches="tight", facecolor="white")
    fig.savefig(svg, format="svg", bbox_inches="tight", facecolor="white")
    fig.savefig(pdf, format="pdf", bbox_inches="tight", facecolor="white")
    plt, _, _, _ = _modules()
    plt.close(fig)
    return {"image_png": base64.b64encode(png.getvalue()).decode("ascii"),
            "image_svg": base64.b64encode(svg.getvalue()).decode("ascii"),
            "image_pdf": base64.b64encode(pdf.getvalue()).decode("ascii")}


def _call_custom_hook(fn, plt, np, sns, *args):
    if not callable(fn):
        return
    fn.__globals__.update({"plt": plt, "np": np, "sns": sns})
    fn(*args)


def _axis_legend_handles(ax, right_ax=None):
    handles, labels = ax.get_legend_handles_labels()
    if right_ax:
        right_handles, right_labels = right_ax.get_legend_handles_labels()
        handles += right_handles; labels += right_labels
    return [(handle, label) for handle, label in zip(handles, labels)
            if label and not label.startswith("_")]


def _short_legend_handles(traces, color_map, Line2D, config=None):
    """Build Matplotlib legend handles for independent style categories."""
    category_labels = (config or {}).get("short_legend_labels") or {}
    color_items, dash_items, marker_items = {}, {}, {}
    for trace in traces:
        label = trace.get("_legend_color_label")
        name = trace.get("name")
        if label and label not in color_items:
            key = trace.get("_series_color_key")
            if key is None:
                key = str(name)[:-7] if str(name).endswith(" (band)") else name
            color_items[label] = color_map.get(key, (trace.get("line") or {}).get("color") or
                                               (trace.get("marker") or {}).get("color") or "#555")
        value = trace.get("_legend_dash_value")
        if value is not None:
            dash_items.setdefault(value, (trace.get("line") or {}).get("dash", "solid"))
        items = trace.get("_legend_marker_items")
        if items:
            for value, symbol in items:
                marker_items.setdefault(value, symbol)
        else:
            value = trace.get("_legend_marker_value")
            symbol = (trace.get("marker") or {}).get("symbol")
            if value is not None and symbol is not None:
                if isinstance(symbol, list): symbol = symbol[0] if symbol else "circle"
                marker_items.setdefault(value, symbol)
    result = []
    def add(handle, label, category, value):
        handle._sbatchman_legend_key = (category, str(value))
        result.append((handle, label))
    def heading(label, category):
        if category_labels.get(category, True) is not False:
            add(Line2D([], [], linestyle="None", marker=None), label, category, "__heading__")
    if color_items:
        heading("Color", "color")
        for label, color in color_items.items():
            add(Line2D([], [], color=color, marker="o", linewidth=2), label, "color", label)
    if dash_items:
        heading("Linestyle", "linestyle")
        for label, dash in dash_items.items():
            add(Line2D([], [], color="#555", linestyle=_DASHES.get(dash, "-"), linewidth=2), str(label), "linestyle", label)
    if marker_items:
        heading("Marker", "marker")
        for label, marker in marker_items.items():
            add(Line2D([], [], color="#555", linestyle="None",
                       marker=_MARKERS.get(marker, marker)), str(label), "marker", label)
    return result


def _marker_legend_handles(traces, color_map, Line2D, style, config):
    """Build full series legend entries for each marker-by category."""
    handles = []
    marker_size = float(config.get("legend_marker_size") or style.get("marker_size", 5))
    for trace in traces:
        items = trace.get("_legend_marker_items")
        if not items or trace.get("showlegend") is False:
            continue
        name = str(trace.get("name") or "")
        series_key = trace.get("_series_color_key", name)
        line = trace.get("line") or {}
        marker = trace.get("marker") or {}
        color = color_map.get(name, color_map.get(series_key, line.get("color") or marker.get("color") or "#555"))
        mode = trace.get("mode", "markers")
        linestyle = _DASHES.get(line.get("dash", "solid"), "-") if "lines" in mode else "None"
        linewidth = float(line.get("width", 1.5)) if "lines" in mode else 0
        for marker_label, symbol in items:
            label = f"{name} — {marker_label}".strip(" —")
            handle = Line2D([], [], color=color, linestyle=linestyle, linewidth=linewidth,
                            marker=_MARKERS.get(symbol, symbol), markersize=marker_size,
                            markerfacecolor=color, markeredgecolor=color)
            handles.append((handle, label))
    return handles


# Gap between a reference line and its label, in points so it is the same on
# linear and log axes at any data range. It is the gap to the text box on the
# default side (above / right); the opposite side is shifted by
# _label_box_slack so the visible gap to the glyphs matches.
LINE_LABEL_GAP_Y_PT = 2  # horizontal lines: label above / below
LINE_LABEL_GAP_X_PT = 3  # vertical lines: label right / left


def _label_box_slack(text):
    """Empty space between a text's bounding box and its glyphs, in points,
    per side as drawn on screen: (left, bottom, right, top).

    Matplotlib sizes each text line with the metrics of "lp", so the box always
    leaves room below the baseline for descenders but little above capitals:
    the two sides differ even for text without descenders. Rotation moves the
    difference to other sides. The box comes from a probe Text and the glyphs
    from a TextPath of the same string, both rotated about the baseline origin
    so their extents are comparable.
    """
    from matplotlib.text import Text
    from matplotlib.textpath import TextPath
    from matplotlib.transforms import Affine2D, IdentityTransform
    fig, prop, label, rotation = text.figure, text.get_fontproperties(), text.get_text(), text.get_rotation()
    renderer = fig.canvas.get_renderer()
    probe = Text(0, 0, label, fontproperties=prop, rotation=rotation, rotation_mode="anchor",
                 ha="left", va="baseline", transform=IdentityTransform())
    probe.set_figure(fig)
    box = probe.get_window_extent(renderer).transformed(Affine2D().scale(72 / renderer.dpi))
    ink = TextPath((0, 0), label, prop=prop).transformed(Affine2D().rotate_deg(rotation)).get_extents()
    return ink.x0 - box.x0, ink.y0 - box.y0, box.x1 - ink.x1, box.y1 - ink.y1


def _draw_reference_lines(ax, config):
    from matplotlib.transforms import offset_copy
    styles = {"solid": "-", "dash": "--", "dot": ":", "dashdot": "-."}
    positions = {"start": .02, "center": .5, "end": .98}
    for axis, items in (("y", config.get("y_lines") or []), ("x", config.get("x_lines") or [])):
        for item in items:
            line = item if isinstance(item, dict) else {"value": item}
            try: value = float(line.get("value"))
            except (TypeError, ValueError): continue
            color = line.get("color") or ("#d62728" if axis == "y" else "#1f77b4")
            try: width = max(.1, float(line.get("width") or 1.5))
            except (TypeError, ValueError): width = 1.5
            linestyle = styles.get(line.get("linestyle", "dash"), "--")
            if axis == "y":
                ax.axhline(value, color=color, linewidth=width, linestyle=linestyle)
            else:
                ax.axvline(value, color=color, linewidth=width, linestyle=linestyle)
            label = str(line.get("label") or "").strip()
            if not label: continue
            position = line.get("label_position", "end")
            fraction = positions.get(position, .98)
            orientation = line.get("label_orientation", "auto")
            if orientation == "auto": orientation = "horizontal" if axis == "y" else "vertical"
            rotation = 90 if orientation == "vertical" else (45 if orientation == "diagonal" else 0)
            side = line.get("label_side")
            if axis == "y":
                below = side == "below"
                text = ax.text(fraction, value, label, color=color, rotation=rotation,
                               ha={"start":"left", "center":"center", "end":"right"}.get(position, "right"),
                               va="top" if below else "bottom", clip_on=True)
                # Above, the box bottom is `pad` from the line; below, put the
                # glyphs as far from it as they are above.
                if below:
                    _, bottom, _, top = _label_box_slack(text)
                    offset = -(LINE_LABEL_GAP_Y_PT + bottom - top)
                else:
                    offset = LINE_LABEL_GAP_Y_PT
                text.set_transform(offset_copy(ax.get_yaxis_transform(), fig=ax.figure, y=offset, units="points"))
            else:
                left = side == "left"
                text = ax.text(value, fraction, label, color=color, rotation=rotation,
                               ha="right" if left else "left",
                               va={"start":"bottom", "center":"center", "end":"top"}.get(position, "top"),
                               clip_on=True)
                # Right, the box's left edge is `pad` from the line; left, put
                # the glyphs as far from it as they are on the right.
                if left:
                    left_slack, _, right_slack, _ = _label_box_slack(text)
                    offset = -(LINE_LABEL_GAP_X_PT + left_slack - right_slack)
                else:
                    offset = LINE_LABEL_GAP_X_PT
                text.set_transform(offset_copy(ax.get_xaxis_transform(), fig=ax.figure, x=offset, units="points"))


def render_matplotlib_plot(df, traces, config, style=None, title="",
                           custom_plot_fn=None, layout_fn=None, legend_fn=None):
    plt, Line2D, np, sns = _modules()
    style = styles.resolve(style)
    sns.set_theme(style="whitegrid" if style.get("grid", True) else "white", context="paper",
                  font=_font_family(style))
    width, height = float(style.get("width_in") or 10), float(style.get("height_in") or 5.6)
    fig, ax = plt.subplots(figsize=(width, height), constrained_layout=True)
    y2_cols = config.get("y2") or []
    y2_cols = {y2_cols} if isinstance(y2_cols, str) else set(y2_cols)
    right_ax = ax.twinx() if y2_cols else None
    colors = style.get("palette") if isinstance(style.get("palette"), list) else styles.OKABE_ITO
    names = list(dict.fromkeys(t.get("_series_color_key", t.get("name")) for t in traces
                               if t.get("name") and not str(t.get("name")).endswith(" (band)")))
    color_map = {name: colors[i % len(colors)] for i, name in enumerate(names)}
    for trace in traces:
        shared_color = trace.get("_shared_category_color")
        if shared_color is not None:
            color_map[trace.get("_series_color_key", trace.get("name"))] = shared_color
    bar_traces = [t for t in traces if t.get("type") == "bar"]
    bar_indexes = {id(t): i for i, t in enumerate(bar_traces)}
    _set_bar_categories(ax, bar_traces)
    _prepare_bar_groups(ax, bar_traces, config)
    handles = []
    if callable(custom_plot_fn):
        _call_custom_hook(custom_plot_fn, plt, np, sns, ax, df, config)
    else:
        for t in traces:
            trace_color = (t.get("line") or {}).get("color") or (t.get("marker") or {}).get("color")
            name = str(t.get("name", ""))
            color_key = name[:-7] if name.endswith(" (band)") else name
            series_key = t.get("_series_color_key", color_key)
            color = color_map.get(series_key, colors[len(handles) % len(colors)]) if style.get("recolor", True) else trace_color
            result = _draw_trace(ax, right_ax, t, config, style, color,
                                 bar_indexes.get(id(t), 0), len(bar_traces) or 1)
            if result: handles.append(result)
    _style_axes(ax, right_ax, config, style, title)
    _draw_reference_lines(ax, config)
    if callable(custom_plot_fn):
        handles = _axis_legend_handles(ax, right_ax)
    elif config.get("short_legend"):
        handles = _short_legend_handles(traces, color_map, Line2D, config)
    elif any(trace.get("_legend_marker_items") for trace in traces):
        handles = _marker_legend_handles(traces, color_map, Line2D, style, config)
    _legend(ax, handles, config, style)
    _fit_value_labels(fig, [(ax, config, "y"), (right_ax, config, "y2")])
    _call_custom_hook(layout_fn, plt, np, sns, fig, ax, config)
    if callable(legend_fn):
        _call_custom_hook(legend_fn, plt, np, sns, fig, np.asarray([[ax]], dtype=object), config,
                          [{"df_data": {"columns": list(df.columns), "rows": df.values.tolist()},
                            "traces": traces}])
    return _encode_figure(fig, int(style.get("dpi", 300)))


def render_matplotlib_grid(panels, rows, cols, style=None, share_x=False, share_y=False,
                           panel_labels=False, legend=None, xgap=.20, ygap=.24, share_legend=True,
                           legend_fn=None, share_x_label=None, share_y_label=None):
    plt, Line2D, np, sns = _modules()
    style = styles.resolve(style)
    sns.set_theme(style="whitegrid" if style.get("grid", True) else "white", context="paper",
                  font=_font_family(style))
    share_x_label = bool(share_x) if share_x_label is None else bool(share_x_label)
    share_y_label = bool(share_y) if share_y_label is None else bool(share_y_label)
    width = float(style.get("width_in") or (4 * cols))
    height = float(style.get("height_in") or (3.3 * rows))
    fig, axes = plt.subplots(rows, cols, figsize=(width, height), squeeze=False,
                             sharex=bool(share_x), sharey=bool(share_y))
    colors = style.get("palette") if isinstance(style.get("palette"), list) else styles.OKABE_ITO
    color_map, all_handles, label_axes = {}, [], []
    shared = {**(panels[0].get("config", {}) if panels else {}), **(legend or {})}
    independent = not share_legend
    for i, panel in enumerate(panels):
        r, c = divmod(i, cols)
        ax = axes[r][c]
        config = panel.get("config", {})
        traces = panel.get("_traces", [])
        y2 = config.get("y2") or []
        y2 = {y2} if isinstance(y2, str) else set(y2)
        right_ax = ax.twinx() if y2 else None
        label_axes += [(ax, config, "y"), (right_ax, config, "y2")]
        bar_traces = [t for t in traces if t.get("type") == "bar"]
        bar_indexes = {id(t): j for j, t in enumerate(bar_traces)}
        _set_bar_categories(ax, bar_traces)
        _prepare_bar_groups(ax, bar_traces, config)
        handles = []
        custom_plot_fn = panel.get("_custom_mpl_plot_fn")
        has_marker_items = any(t.get("_legend_marker_items") for t in traces)
        if callable(custom_plot_fn):
            _call_custom_hook(custom_plot_fn, plt, np, sns, ax, panel.get("_df_data"), config)
            handles = _axis_legend_handles(ax, right_ax)
            for result in handles:
                if result[1] not in {name for _, name in all_handles}:
                    all_handles.append(result)
        else:
            for t in traces:
                name = t.get("name")
                color_key = str(name)[:-7] if str(name).endswith(" (band)") else name
                series_key = t.get("_series_color_key", color_key)
                if series_key not in color_map:
                    color_map[series_key] = colors[len(color_map) % len(colors)]
                if t.get("_shared_category_color") is not None:
                    color_map[series_key] = t["_shared_category_color"]
                if not style.get("recolor", True):
                    color_map[series_key] = (t.get("line") or {}).get("color") or (t.get("marker") or {}).get("color") or colors[0]
                try:
                    result = _draw_trace(ax, right_ax, t, config, style, color_map[series_key],
                                         bar_indexes.get(id(t), 0), len(bar_traces) or 1)
                except Exception as exc:
                    title = str(config.get("title") or "").strip()
                    panel_name = f" ({title})" if title else ""
                    raise ValueError(f"Grid panel {i + 1}{panel_name}: {exc}") from exc
                if result:
                    handles.append(result)
                    if not config.get("short_legend") and not has_marker_items and name not in {n for _, n in all_handles}:
                        all_handles.append(result)
        if has_marker_items and not config.get("short_legend") and not callable(custom_plot_fn):
            handles = _marker_legend_handles(traces, color_map, Line2D, style, config)
            for result in handles:
                if result[1] not in {name for _, name in all_handles}:
                    all_handles.append(result)
        if config.get("short_legend") and not callable(custom_plot_fn):
            handles = _short_legend_handles(traces, color_map, Line2D, config)
            for result in handles:
                key = getattr(result[0], "_sbatchman_legend_key", ("label", result[1]))
                if key not in {getattr(handle, "_sbatchman_legend_key", ("label", name))
                               for handle, name in all_handles}:
                    all_handles.append(result)
        _style_axes(ax, right_ax, config, style, config.get("title", ""))
        _draw_reference_lines(ax, config)
        if share_x_label and r < rows - 1:
            ax.set_xlabel("")
        if share_y and c > 0:
            ax.tick_params(axis="y", labelleft=False)
        if share_y_label and c > 0:
            ax.set_ylabel("")
        elif share_y_label:
            ax.yaxis.set_label_position("left")
            ax.tick_params(axis="y", labelleft=True)
        panel_legend_config = {**shared, **config}
        if independent:
            panel_legend_config = {
                **config,
                "legend_position": config.get("legend_position", shared.get("position", "right")),
                "legend_title": config.get("legend_title") or shared.get("title", ""),
                "show_legend": config.get("show_legend", True) is not False,
            }
            _legend(ax, handles, panel_legend_config, style)
        if panel_labels:
            label = f"({chr(97 + i)})" if panel_labels is True else str(panel_labels[i]) if i < len(panel_labels) else ""
            if label:
                ax.text(.02, .98, label, transform=ax.transAxes, ha="left", va="top", fontweight="bold")
    for i in range(len(panels), rows * cols):
        axes[i // cols][i % cols].set_visible(False)
    if shared.get("show", True) and not independent and all_handles:
        orientation = shared.get("legend_orientation") or style.get("legend_orientation", "auto")
        position = shared.get("position", "right")
        horizontal = orientation == "horizontal" or (orientation == "auto" and position in ("top", "bottom"))
        if horizontal and position == "right":
            position = "top"
        ncols = int(shared.get("legend_columns") or style.get("legend_columns") or 0)
        nrows = int(shared.get("legend_rows") or style.get("legend_rows") or 0)
        if not ncols:
            ncols = max(1, math.ceil(len(all_handles) / nrows)) if nrows else (len(all_handles) if horizontal else 1)
        loc = {"right": "center left", "top": "lower center", "bottom": "upper center"}.get(position, "center left")
        anchor = {"right": (1.01, .5), "top": (.5, 1.01), "bottom": (.5, -.01)}.get(position, (1.01, .5))
        fig.legend([h for h, _ in all_handles], [n for _, n in all_handles],
                   title=shared.get("title") or shared.get("legend_title") or None,
                   loc=loc, bbox_to_anchor=anchor,
                   ncol=ncols, fontsize=style.get("legend_size", 10), frameon=False)
    fig.tight_layout()
    if rows > 1 or cols > 1:
        fig.subplots_adjust(wspace=max(0, float(xgap)), hspace=max(0, float(ygap)))
    _fit_value_labels(fig, label_axes)
    # Run per-panel layout hooks last so axes edits win over default styling,
    # and the optional figure-level legend hook can replace the shared legend.
    for i, panel in enumerate(panels):
        _call_custom_hook(panel.get("_matplotlib_layout_fn"), plt, np, sns,
                          fig, axes[i // cols][i % cols], panel.get("config", {}))
    if callable(legend_fn):
        panel_data = [{"df_data": p.get("_df_data", {"columns": [], "rows": []}),
                       "traces": p.get("_traces", [])} for p in panels]
        _call_custom_hook(legend_fn, plt, np, sns, fig, axes,
                          panels[0].get("config", {}) if panels else {}, panel_data)
    return _encode_figure(fig, int(style.get("dpi", 300)))
