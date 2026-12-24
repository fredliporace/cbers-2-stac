"""
Render the STAC API usage report as one HTML file, without external files.

User agents, paths and error messages are written by the callers of a public
API, so every value from the report is escaped.
"""

import math
from html import escape
from typing import Any, Dict, List, Optional, Sequence, Tuple

ENDPOINTS = ("search POST", "search GET", "landing", "canary", "rejected")
WIDTH = 900
LEFT = 56
PLOT_HEIGHT = 180
BASE = PLOT_HEIGHT + 10
# Map cells have 10 degrees and this size
CELL = 24
MAP_LEFT = 40
MAP_TOP = 6

STYLE = """
:root {
  color-scheme: light;
  --page: #f9f9f9; --surface: #ffffff; --ink: #191919; --ink-2: #666666;
  --grid: #e7e7e7; --axis: #c2c2c2; --border: rgba(11,11,11,.1);
  --s1: #257de0; --s2: #f47230; --s3: #00b894; --s4: #f2a600; --s5: #ee7fac;
  --q1: #cce3fd; --q2: #84b9f3; --q3: #338ced; --q4: #1b64be; --q5: #0e3d7e;
}
@media (prefers-color-scheme: dark) {
  :root {
    color-scheme: dark;
    --page: #0b0b0b; --surface: #191919; --ink: #efefef; --ink-2: #9c9c9c;
    --grid: #303030; --axis: #474747; --border: rgba(255,255,255,.1);
    --s1: #338ced; --s2: #e76624; --s3: #00a888; --s4: #d28e05; --s5: #e24d8b;
    --q1: #0e3d7e; --q2: #1b64be; --q3: #338ced; --q4: #84b9f3; --q5: #cce3fd;
  }
}
* { box-sizing: border-box; }
body { margin: 0; background: var(--page); color: var(--ink);
  font: 15px/1.5 system-ui, -apple-system, "Segoe UI", sans-serif; }
main { max-width: 1000px; margin: 0 auto; padding: 32px 16px 64px; }
h1 { font-size: 26px; margin: 0; }
h2 { font-size: 19px; margin: 40px 0 4px; }
h3 { font-size: 15px; margin: 0 0 8px; }
p { margin: 4px 0 12px; max-width: 75ch; }
.card p { margin-bottom: 0; max-width: none; }
.note, figcaption, summary { color: var(--ink-2); font-size: 13px; }
.card, figure { background: var(--surface); border: 1px solid var(--border);
  border-radius: 8px; padding: 16px; margin: 12px 0; }
.tiles { display: grid; gap: 12px; margin: 20px 0;
  grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); }
.tiles .card { margin: 0; }
.tiles b { display: block; font-size: 26px; font-weight: 600; line-height: 1.3; }
.tiles span { color: var(--ink-2); font-size: 13px; }
.scroll { overflow-x: auto; }
svg { display: block; width: 100%; min-width: 640px; height: auto; }
svg text { fill: var(--ink-2); font-size: 12px; font-variant-numeric: tabular-nums; }
[data-tip]:hover, [data-tip]:focus { filter: brightness(1.12); outline: none; }
.legend { display: flex; flex-wrap: wrap; gap: 4px 16px; margin: 0 0 8px;
  font-size: 13px; color: var(--ink-2); }
.legend i { display: inline-block; width: 10px; height: 10px; border-radius: 2px;
  margin-right: 6px; }
table { border-collapse: collapse; width: 100%; font-size: 13px; }
th, td { text-align: left; padding: 6px 12px 6px 0; vertical-align: top;
  border-bottom: 1px solid var(--grid); overflow-wrap: anywhere; }
th { color: var(--ink-2); font-weight: 500; overflow-wrap: normal; }
.num { text-align: right; font-variant-numeric: tabular-nums; white-space: nowrap; }
code { font: 12px/1.4 ui-monospace, Consolas, monospace; overflow-wrap: anywhere; }
details { margin: 8px 0; }
summary { cursor: pointer; }
#tip { position: fixed; pointer-events: none; display: none; max-width: 320px;
  white-space: pre-line; background: var(--ink); color: var(--surface);
  font-size: 12px; padding: 6px 8px; border-radius: 4px; z-index: 1; }
"""

SCRIPT = """
const tip = document.getElementById('tip');
function show(target, x, y) {
  tip.textContent = target.dataset.tip;
  tip.style.display = 'block';
  const box = tip.getBoundingClientRect();
  tip.style.left = Math.max(4, Math.min(x + 12, innerWidth - box.width - 4)) + 'px';
  tip.style.top = Math.max(4, y - box.height - 12) + 'px';
}
document.querySelectorAll('[data-tip]').forEach((mark) => {
  mark.addEventListener('pointermove', (ev) => show(mark, ev.clientX, ev.clientY));
  mark.addEventListener('focus', () => {
    const box = mark.getBoundingClientRect();
    show(mark, box.left, box.top);
  });
  for (const name of ['pointerleave', 'blur']) {
    mark.addEventListener(name, () => { tip.style.display = 'none'; });
  }
});
"""


def number(value: Any) -> str:
    """Return a number with separators, a dash if there is none."""
    if value is None:
        return "-"
    return f"{value:,}" if isinstance(value, (int, float)) else str(value)


def table(rows: Sequence[Dict[str, Any]], columns: Dict[str, str]) -> str:
    """Return a table with these columns, given as key and heading."""
    if not rows:
        return '<p class="note">None in this period.</p>'
    numeric = {
        key
        for key in columns
        if all(isinstance(row.get(key, 0), (int, float, type(None))) for row in rows)
    }

    def cell(tag: str, key: str, text: str) -> str:
        css = ' class="num"' if key in numeric else ""
        return f"<{tag}{css}>{escape(text)}</{tag}>"

    head = "".join(cell("th", key, title) for key, title in columns.items())
    body = "".join(
        "<tr>"
        + "".join(
            cell("td", key, number(row.get(key, 0 if key in numeric else "")))
            for key in columns
        )
        + "</tr>"
        for row in rows
    )
    return (
        f'<div class="scroll"><table><thead><tr>{head}</tr></thead>'
        f"<tbody>{body}</tbody></table></div>"
    )


def top_table(
    rows: Sequence[Dict[str, Any]], columns: Dict[str, str], most: int = 12
) -> str:
    """Return a table of the first rows, with the others in a closed section."""
    html = table(rows[:most], columns)
    if len(rows) > most:
        html += (
            f"<details><summary>{len(rows) - most:,} more</summary>"
            f"{table(rows[most:], columns)}</details>"
        )
    return html


def axis_step(peak: float) -> int:
    """Return a round step that divides the axis in at most five parts."""
    raw = max(peak / 5, 1)
    power = 10 ** math.floor(math.log10(raw))
    return next(int(m * power) for m in (1, 2, 5, 10) if m * power >= raw)


def column_chart(
    rows: Sequence[Dict[str, Any]], label: str, series: Sequence[Tuple[str, str]]
) -> str:
    """Return stacked columns, one for each row, as SVG and as a table."""
    peak = max((sum(row.get(key, 0) for key, _ in series) for row in rows), default=0)
    step = axis_step(peak)
    top = max(math.ceil(peak / step), 1) * step
    slot = (WIDTH - LEFT) / max(len(rows), 1)
    # The labels have about 60 units each, so some are left out
    every = math.ceil(60 / slot)
    parts = [horizontal_axis(top, step)]
    for pos, row in enumerate(rows):
        left = LEFT + slot * pos
        parts.append(stacked_column(row, label, series, (left, slot, top)))
        if pos % every == 0:
            # The year is in the period of the report
            text = str(row[label])[5:] if label == "day" else str(row[label])
            parts.append(
                f'<text x="{left + slot / 2:.1f}" y="{BASE + 18}" '
                f'text-anchor="middle">{escape(text)}</text>'
            )
    columns = {label: label.capitalize(), **{key: key for key, _ in series}}
    return (
        f'{legend(series)}<div class="scroll">'
        f'<svg viewBox="0 0 {WIDTH + 12} {BASE + 26}" role="group" '
        f'aria-label="Chart, the table below has its values">{"".join(parts)}</svg>'
        f"</div><details><summary>Table</summary>{table(rows, columns)}</details>"
    )


def horizontal_axis(top: int, step: int) -> str:
    """Return the grid lines and their values."""
    parts = []
    for tick in range(0, top + 1, step):
        pos = BASE - tick / top * PLOT_HEIGHT
        color = "axis" if tick == 0 else "grid"
        parts.append(
            f'<line x1="{LEFT}" x2="{WIDTH}" y1="{pos:.1f}" y2="{pos:.1f}" '
            f'stroke="var(--{color})"/><text x="{LEFT - 8}" y="{pos + 4:.1f}" '
            f'text-anchor="end">{tick:,}</text>'
        )
    return "".join(parts)


def stacked_column(
    row: Dict[str, Any],
    label: str,
    series: Sequence[Tuple[str, str]],
    place: Tuple[float, float, int],
) -> str:
    """Return the column of a row, whose place is left, width and axis top."""
    left, slot, top = place
    heights = [
        (row[key] / top * PLOT_HEIGHT, color) for key, color in series if row.get(key)
    ]
    thick = min(24.0, slot * 0.7)
    level, marks = float(BASE), []
    for pos, (height, color) in enumerate(heights, start=1):
        # The gap separates the segments, a thin one is kept visible
        shown = max(height if pos == len(heights) else height - 2, 1)
        marks.append(
            segment(
                (left + (slot - thick) / 2, level - shown, thick, shown),
                pos == len(heights),
                color,
            )
        )
        level -= height
    return (
        f'<g tabindex="0" data-tip="{escape(column_tip(row, label, series))}">'
        f'<rect x="{left:.1f}" y="10" width="{slot:.1f}" '
        f'height="{PLOT_HEIGHT}" fill="transparent"/>{"".join(marks)}</g>'
    )


def column_tip(
    row: Dict[str, Any], label: str, series: Sequence[Tuple[str, str]]
) -> str:
    """Return the text shown for a column, one value in each line."""
    values = [(row[key], key) for key, _ in series if row.get(key, 0)]
    lines = [str(row[label])]
    if len(series) > 1:
        lines.append(f"{sum(value for value, _ in values):,} in total")
    return "\n".join(lines + [f"{value:,} {key}" for value, key in values])


def legend(series: Sequence[Tuple[str, str]]) -> str:
    """Return the names of the colors, nothing if there is only one."""
    if len(series) < 2:
        return ""
    keys = "".join(
        f'<span><i style="background:var(--{color})"></i>{escape(name)}</span>'
        for name, color in series
    )
    return f'<div class="legend">{keys}</div>'


def segment(box: Tuple[float, float, float, float], rounded: bool, color: str) -> str:
    """Return one segment, with round corners at the end of the column."""
    left, top, width, height = box
    curve = min(4.0, height, width / 2) if rounded else 0.0
    return (
        f'<path fill="var(--{color})" d="M{left:.1f} {top + height:.1f}'
        f"V{top + curve:.1f}q0 {-curve:.1f} {curve:.1f} {-curve:.1f}"
        f"H{left + width - curve:.1f}q{curve:.1f} 0 {curve:.1f} {curve:.1f}"
        f'V{top + height:.1f}Z"/>'
    )


def coordinate(value: int, positive: str, negative: str) -> str:
    """Return a longitude or latitude with its hemisphere."""
    return f"{abs(value)}°{positive if value > 0 else negative if value < 0 else ''}"


def area_map(areas: Sequence[Dict[str, Any]]) -> str:
    """Return a world grid where darker cells have more searches."""
    peak = max((area["searches"] for area in areas), default=1)
    parts, rows = [map_grid()], []
    for area in areas:
        west, south, count = area["west"], area["south"], area["searches"]
        name = (
            f'{coordinate(west, "E", "W")} to {coordinate(west + 10, "E", "W")}, '
            f'{coordinate(south, "N", "S")} to {coordinate(south + 10, "N", "S")}'
        )
        rows.append({"area": name, "searches": count})
        # A few cells have most of the searches, so the scale is logarithmic
        level = 1 + min(int(math.log(count) / math.log(peak + 1) * 5), 4)
        parts.append(
            f'<rect tabindex="0" x="{MAP_LEFT + (west + 180) // 10 * CELL + 1}" '
            f'y="{MAP_TOP + (80 - south) // 10 * CELL + 1}" width="{CELL - 2}" '
            f'height="{CELL - 2}" rx="2" fill="var(--q{level})" '
            f'data-tip="{escape(f"{count:,} searches{chr(10)}{name}")}"/>'
        )
    limits = [math.ceil((peak + 1) ** (level / 5)) for level in range(5)]
    keys = [(f"from {limit:,}", f"q{pos}") for pos, limit in enumerate(limits, 1)]
    return (
        f'{legend(keys)}<div class="scroll">'
        f'<svg viewBox="0 0 {MAP_LEFT + 36 * CELL + 20} {MAP_TOP + 18 * CELL + 24}" '
        f'role="group" aria-label="Map, the table below has its values">'
        f'{"".join(parts)}</svg></div><details><summary>Table</summary>'
        f'{table(rows, {"area": "Area", "searches": "Searches"})}</details>'
    )


def map_grid() -> str:
    """Return the parallels and meridians, with their coordinates."""
    right, bottom = MAP_LEFT + 36 * CELL, MAP_TOP + 18 * CELL
    parts = []
    for lat in range(-90, 91, 30):
        pos = MAP_TOP + (90 - lat) // 10 * CELL
        parts.append(
            f'<line x1="{MAP_LEFT}" x2="{right}" y1="{pos}" y2="{pos}" '
            f'stroke="var(--{"grid" if lat else "axis"})"/>'
            f'<text x="{MAP_LEFT - 6}" y="{pos + 4}" text-anchor="end">'
            f'{coordinate(lat, "N", "S")}</text>'
        )
    for lon in range(-180, 181, 30):
        pos = MAP_LEFT + (lon + 180) // 10 * CELL
        parts.append(
            f'<line x1="{pos}" x2="{pos}" y1="{MAP_TOP}" y2="{bottom}" '
            f'stroke="var(--{"grid" if lon else "axis"})"/>'
            f'<text x="{pos}" y="{bottom + 16}" text-anchor="middle">'
            f'{coordinate(lon, "E", "W")}</text>'
        )
    return "".join(parts)


def tiles(report: Dict[str, Any]) -> str:
    """Return the main figures."""
    requests, latency = report["requests"], report["latency"]
    items = [
        (number(requests["total"]), "requests"),
        (number(requests["total"] - requests["canary"]), "without the canary"),
        (number(requests["4xx"]), "4xx responses"),
        (number(requests["5xx"]), "5xx responses"),
        (f"{number(latency['p50'])} s", "median search duration"),
        (f"{number(latency['p95'])} s", "95% of searches within"),
    ]
    cards = "".join(
        f'<div class="card"><b>{escape(value)}</b><span>{escape(name)}</span></div>'
        for value, name in items
    )
    return f'<div class="tiles">{cards}</div>'


def requests_section(report: Dict[str, Any]) -> str:
    """Return the volume charts."""
    requests = report["requests"]
    colors = [(name, f"s{pos}") for pos, name in enumerate(ENDPOINTS, start=1)]
    status = table(
        requests["by_status"],
        {"endpoint": "Endpoint", "status": "Status", "requests": "Requests"},
    )
    return f"""
<h2>Requests</h2>
<p>API Gateway counted {requests["total"]:,} requests and logged
{requests["logged"]:,} of them. The other {requests["rejected"]:,} are shown as
rejected: they match no path or method of the API, and API Gateway answers them
with an error without logging them. Days are in UTC, and the first and the last
may be incomplete.</p>
<figure><h3>Requests per day</h3>
{column_chart(requests["days"], "day", colors)}</figure>
<figure><h3>4xx responses per day</h3>
{column_chart(requests["days"], "day", [("4xx", "s1")])}</figure>
<figure><h3>5xx responses per day</h3>
{column_chart(requests["days"], "day", [("5xx", "s1")])}</figure>
<div class="card"><h3>Logged requests by endpoint and status</h3>{status}</div>
<figure><h3>Logged requests per month, without the canary</h3>
{column_chart(report["history"], "month", [("requests", "s1")])}
<figcaption>Since the API was created. Rejected requests are not included, and
the last month ends with the period of this report.</figcaption></figure>
"""


def callers_tables(callers: Dict[str, Any]) -> str:
    """Return the user agents and networks of the callers of an endpoint."""
    counts = {"requests": "Requests", "addresses": "Addresses"}
    agents = {"agent": "User agent", "kind": "Kind", **counts}
    networks = {"network": "Network", "country": "Country", **counts}
    return f"""
<div class="card"><h3>By user agent</h3>{top_table(callers["agents"], agents)}</div>
<div class="card"><h3>By network</h3>{top_table(callers["networks"], networks)}
<p class="note">The country is where the network is registered, which may not be
where the caller is.</p></div>
"""


def origin_section(report: Dict[str, Any]) -> str:
    """Return the callers of each endpoint."""
    landing, access = report["landing_callers"], report["access"]
    html = "<h2>Origin</h2>"
    if access:
        html += f"""
<h3>Search, {access["search"]["requests"]:,} requests from
{access["search"]["addresses"]:,} addresses</h3>
<p class="note">From the access logs, whose first entry in this period is from
{escape(access["since"])} UTC.</p>
{callers_tables(access["search"])}
<div class="card"><h3>Rejected paths</h3>
{top_table(access["rejected"],
           {"path": "Path", "status": "Status", "requests": "Requests"})}</div>
"""
    else:
        html += """
<p>The origin of the search requests is not known, because the API stage has no
access logs for this period. Only the landing page logs its callers.</p>
"""
    return f"""{html}
<h3>Landing page, {landing["requests"]:,} requests from
{landing["addresses"]:,} addresses</h3>
{callers_tables(landing)}
"""


def searches_section(report: Dict[str, Any]) -> str:
    """Return what is searched."""
    searches = report["searches"]
    count = {"searches": "Searches"}
    unreadable = (
        f" Another {searches['unreadable']:,} could not be read."
        if searches["unreadable"]
        else ""
    )
    return f"""
<h2>Searches</h2>
<p>{searches["searches"]:,} logged queries, including the canary's. Searches that
fail before the query is built are not included.{unreadable}</p>
<figure><h3>Center of the searched areas</h3>{area_map(searches["areas"])}
<figcaption>Cells of 10 by 10 degrees. Not on the map:
{searches["no_area"]:,} searches with no area, or with one that spans at least
half of the globe.</figcaption></figure>
<div class="card"><h3>Collections</h3>
{top_table(searches["collections"], {"name": "Collection", **count})}</div>
<div class="card"><h3>First year of the searched dates</h3>
{top_table(searches["years"], {"name": "Year", **count})}</div>
<div class="card"><h3>Page size</h3>
{top_table(searches["limits"], {"name": "Items per page", **count}, 8)}</div>
<div class="card"><h3>Other filters</h3>
{top_table(searches["filters"], {"name": "Property", **count})}</div>
"""


def errors_section(report: Dict[str, Any]) -> str:
    """Return the tracebacks, the 5xx incidents and the search duration."""
    errors = "".join(error_card(group) for group in report["errors"])
    incidents = [
        {
            **incident,
            "causes": ", ".join(
                f"{cause} ({count:,})" for cause, count in incident["causes"].items()
            ),
        }
        for incident in report["incidents"]
    ]
    span = {"first": "First (UTC)", "last": "Last (UTC)"}
    durations = {"calls": "Calls", "p50": "Median (s)", "p95": "95% within (s)"}
    latency = report["latency"]
    return f"""
<h2>Errors</h2>
<p>InvalidRequestError and RequestError are invalid requests, with status 400. The
others are errors of the server, with status 500 or 503. Before issue #123 was
fixed the search endpoint returned status 400 for all of them.</p>
{errors or '<p class="note">None in this period.</p>'}
<h2>5xx responses</h2>
<p>Responses less than 30 minutes apart are one row. In this period
{latency["timeouts"]:,} search calls reached the lambda's time limit and
{report["crashes"]:,} log lines report a crash of the lambda.</p>
<div class="card">{top_table(sorted(incidents, key=lambda row: -row["requests"]),
    {**span, "requests": "Requests", "causes": "Causes"})}</div>
<div class="card"><h3>Failed calls from the search lambda to OpenSearch</h3>
{table(report["backend"], {"status": "Status", "calls": "Calls", **span})}</div>
<div class="card"><h3>Search duration by number of items returned</h3>
{table(latency["by_items"], {"items": "Items", **durations})}</div>
"""


def error_card(group: Dict[str, Any]) -> str:
    """Return one group of errors."""
    sample = (
        f"<details><summary>Last query with this error</summary>"
        f"<code>{escape(group['sample'])}</code></details>"
        if group["sample"]
        else ""
    )
    return f"""
<div class="card"><h3>{group["count"]:,} × {escape(group["error"])}</h3>
<p class="note">{escape(group["endpoint"])}, in {escape(group["function"])}
({escape(group["line"])}), from {escape(group["first"])} to
{escape(group["last"])} UTC</p>{sample}</div>
"""


def render_html(report: Dict[str, Any], title: Optional[str] = None) -> str:
    """Return the report as an HTML document."""
    title = escape(title or f"STAC API usage: {report['api']}")
    sections: List[str] = [
        tiles(report),
        requests_section(report),
        origin_section(report),
        searches_section(report),
        errors_section(report),
    ]
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title}</title>
<style>{STYLE}</style>
</head>
<body>
<main>
<h1>{title}</h1>
<p class="note">{escape(report["start"])} to {escape(report["end"])} UTC, stage
{escape(report["stage"])}</p>
{"".join(sections)}
</main>
<div id="tip" role="status"></div>
<script>{SCRIPT}</script>
</body>
</html>
"""
