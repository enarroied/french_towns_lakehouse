"""Render a polished star-schema reference page from dbt + dbterd artifacts.

The relationship extraction and model/column metadata come from ``dbterd`` JSON
output generated from dbt's ``manifest.json``. This module only presents that
data as a static HTML page published under ``/docs/star-schema.html``.
"""

from __future__ import annotations

import argparse
import html
import json
import math
import re
from collections import Counter
from collections import defaultdict
from pathlib import Path
from typing import Any


GROUP_DEFS = (
    ("dim", "Dimensions", "dimensions", "dim"),
    ("fact", "Facts", "facts", "fact"),
    ("bridge", "Bridges", "bridges", "bridge"),
    ("other", "Other models", "other-models", "other"),
)

NODE_WIDTH = 220.0
NODE_HEIGHT = 58.0
COL_GAP = 26.0
ROW_GAP = 22.0
GROUP_GAP = 58.0
MARGIN = 24.0


def _safe_id(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]", "_", name)


def _model_name(unique_id: str, node: dict[str, Any]) -> str:
    raw_name = str(node.get("name") or unique_id)
    return raw_name.rsplit(".", 1)[-1]


def _classify_model(unique_id: str, model_name: str, manifest: dict[str, Any]) -> str:
    manifest_node = manifest.get("nodes", {}).get(unique_id, {})
    original_path = str(manifest_node.get("original_file_path", ""))
    parts = Path(original_path).parts
    if "dim" in parts or model_name.startswith("dim_"):
        return "dim"
    if "fact" in parts or model_name.startswith("fact_"):
        return "fact"
    if "bridge" in parts or model_name.startswith("bridge_"):
        return "bridge"
    return "other"


def _edge_label(edge: dict[str, Any]) -> str:
    from_cols = ", ".join(edge.get("from_columns") or []) or "?"
    to_cols = ", ".join(edge.get("to_columns") or []) or "?"
    return f"{from_cols} → {to_cols}"


def _cardinality_label(value: str | None) -> str:
    return {"n1": "many → one", "1n": "one → many", "11": "one → one"}.get(
        value or "", value or "—"
    )


def _normalize(
    erd: dict[str, Any], manifest: dict[str, Any]
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    nodes: dict[str, dict[str, Any]] = {}
    for raw_node in erd.get("nodes", []):
        unique_id = str(raw_node.get("id", ""))
        name = _model_name(unique_id, raw_node)
        nodes[unique_id] = {
            "id": unique_id,
            "name": name,
            "anchor": f"model-{_safe_id(name).lower()}",
            "group": _classify_model(unique_id, name, manifest),
            "description": str(raw_node.get("description") or "").strip(),
            "columns": list(raw_node.get("columns") or []),
        }

    edges: list[dict[str, Any]] = []
    for raw_edge in erd.get("edges", []):
        from_id = str(raw_edge.get("from_id", ""))
        to_id = str(raw_edge.get("to_id", ""))
        edges.append(
            {
                "id": str(raw_edge.get("id", "")),
                "from_id": from_id,
                "to_id": to_id,
                "from_name": nodes.get(from_id, {}).get(
                    "name", from_id.rsplit(".", 1)[-1]
                ),
                "to_name": nodes.get(to_id, {}).get("name", to_id.rsplit(".", 1)[-1]),
                "from_columns": list(raw_edge.get("from_columns") or []),
                "to_columns": list(raw_edge.get("to_columns") or []),
                "cardinality": raw_edge.get("cardinality"),
                "label": _edge_label(raw_edge),
            }
        )
    return nodes, edges


def _layout_nodes(
    nodes: dict[str, dict[str, Any]], edges: list[dict[str, Any]]
) -> tuple[dict[str, dict[str, Any]], float, float]:
    incoming_counts = Counter(edge["to_id"] for edge in edges)
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for node in nodes.values():
        grouped[node["group"]].append(node)

    group_layouts: list[tuple[str, list[dict[str, Any]], int, float, float]] = []
    inner_width = 0.0
    for key, _label, _anchor, _ in GROUP_DEFS:
        items = grouped.get(key)
        if not items:
            continue
        if key == "dim":
            items = sorted(
                items,
                key=lambda node: (incoming_counts.get(node["id"], 0), node["name"]),
            )
        else:
            items = sorted(items, key=lambda node: node["name"])
        columns = min(4, len(items))
        rows = math.ceil(len(items) / columns)
        width = columns * NODE_WIDTH + (columns - 1) * COL_GAP
        height = rows * NODE_HEIGHT + (rows - 1) * ROW_GAP
        group_layouts.append((key, items, columns, width, height))
        inner_width = max(inner_width, width)

    svg_width = inner_width + 2 * MARGIN
    layout: dict[str, dict[str, Any]] = {}
    y_cursor = MARGIN
    for _key, items, columns, _width, height in group_layouts:
        for index, node in enumerate(items):
            row, column = divmod(index, columns)
            row_count = min(columns, len(items) - row * columns)
            row_width = row_count * NODE_WIDTH + (row_count - 1) * COL_GAP
            row_start = MARGIN + (inner_width - row_width) / 2
            x = row_start + column * (NODE_WIDTH + COL_GAP)
            y = y_cursor + row * (NODE_HEIGHT + ROW_GAP)
            layout[node["id"]] = {
                **node,
                "x": x,
                "y": y,
                "cx": x + NODE_WIDTH / 2,
                "cy": y + NODE_HEIGHT / 2,
                "right": x + NODE_WIDTH,
                "bottom": y + NODE_HEIGHT,
            }
        y_cursor += height + GROUP_GAP
    svg_height = y_cursor - GROUP_GAP + MARGIN
    return layout, svg_width, svg_height


def _assign_side_points(
    groups: dict[tuple[str, str], list[tuple[int, float, str]]],
    layout: dict[str, dict[str, Any]],
    points: list[dict[str, tuple[float, float]]],
) -> None:
    for (node_id, side), entries in groups.items():
        node = layout[node_id]
        ordered = sorted(entries, key=lambda item: item[1])
        count = len(ordered)
        for index, (edge_index, _other, end_name) in enumerate(ordered, start=1):
            fraction = index / (count + 1)
            if side in ("top", "bottom"):
                px = node["x"] + NODE_WIDTH * fraction
                py = node["y"] if side == "top" else node["bottom"]
            else:
                px = node["right"] if side == "right" else node["x"]
                py = node["y"] + NODE_HEIGHT * fraction
            points[edge_index][end_name] = (px, py)


def _bezier_point(
    start: tuple[float, float],
    control1: tuple[float, float],
    control2: tuple[float, float],
    end: tuple[float, float],
    t: float,
) -> tuple[float, float]:
    one_minus_t = 1 - t
    x = (
        one_minus_t**3 * start[0]
        + 3 * one_minus_t**2 * t * control1[0]
        + 3 * one_minus_t * t**2 * control2[0]
        + t**3 * end[0]
    )
    y = (
        one_minus_t**3 * start[1]
        + 3 * one_minus_t**2 * t * control1[1]
        + 3 * one_minus_t * t**2 * control2[1]
        + t**3 * end[1]
    )
    return x, y


def _build_edge_paths(
    layout: dict[str, dict[str, Any]], edges: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    geometries: list[dict[str, Any]] = []
    start_groups: dict[tuple[str, str], list[tuple[int, float, str]]] = defaultdict(
        list
    )
    end_groups: dict[tuple[str, str], list[tuple[int, float, str]]] = defaultdict(list)

    for edge in edges:
        child = layout.get(edge["from_id"])
        parent = layout.get(edge["to_id"])
        if not child or not parent:
            continue
        if parent["cy"] < child["cy"] - 3:
            direction, start_side, end_side = "up", "top", "bottom"
            start_other, end_other = parent["cx"], child["cx"]
        elif parent["cy"] > child["cy"] + 3:
            direction, start_side, end_side = "down", "bottom", "top"
            start_other, end_other = parent["cx"], child["cx"]
        elif parent["cx"] >= child["cx"]:
            direction, start_side, end_side = "right", "right", "left"
            start_other, end_other = parent["cy"], child["cy"]
        else:
            direction, start_side, end_side = "left", "left", "right"
            start_other, end_other = parent["cy"], child["cy"]
        edge_index = len(geometries)
        geometries.append(
            {
                "edge": edge,
                "direction": direction,
                "child": child,
                "parent": parent,
            }
        )
        start_groups[(child["id"], start_side)].append(
            (edge_index, start_other, "start")
        )
        end_groups[(parent["id"], end_side)].append((edge_index, end_other, "end"))

    points: list[dict[str, tuple[float, float]]] = [{} for _ in geometries]
    _assign_side_points(start_groups, layout, points)
    _assign_side_points(end_groups, layout, points)

    result: list[dict[str, Any]] = []
    for index, geometry in enumerate(geometries):
        edge = geometry["edge"]
        direction = geometry["direction"]
        start = points[index]["start"]
        end = points[index]["end"]
        if direction in ("up", "down"):
            delta = abs(end[1] - start[1])
            bend = max(28.0, delta * 0.42)
            sign = -1 if direction == "up" else 1
            control1 = (start[0], start[1] + sign * bend)
            control2 = (end[0], end[1] - sign * bend)
        else:
            delta = abs(end[0] - start[0])
            bend = max(24.0, delta * 0.42)
            sign = 1 if direction == "right" else -1
            control1 = (start[0] + sign * bend, start[1])
            control2 = (end[0] - sign * bend, end[1])
        path = (
            f"M {start[0]:.1f} {start[1]:.1f} "
            f"C {control1[0]:.1f} {control1[1]:.1f} "
            f"{control2[0]:.1f} {control2[1]:.1f} "
            f"{end[0]:.1f} {end[1]:.1f}"
        )
        mid_x, mid_y = _bezier_point(start, control1, control2, end, 0.5)
        result.append(
            {
                "edge": edge,
                "path": path,
                "label_x": mid_x,
                "label_y": mid_y,
            }
        )
    return result


def _render_svg_diagram(
    nodes: dict[str, dict[str, Any]], edges: list[dict[str, Any]]
) -> str:
    if not nodes:
        return '<p class="empty-note">No dbt models found in the manifest.</p>'
    layout, svg_width, svg_height = _layout_nodes(nodes, edges)
    edge_paths = _build_edge_paths(layout, edges)

    parts: list[str] = [
        f'<svg class="schema-svg" viewBox="0 0 {svg_width:.0f} {svg_height:.0f}" '
        'role="img" aria-label="Star schema entity relationship diagram">',
        "<defs>",
        '<marker id="schema-arrow" viewBox="0 0 10 10" refX="8.5" refY="5" '
        'markerWidth="7" markerHeight="7" orient="auto-start-reverse">',
        '<path d="M 0 1 L 10 5 L 0 9 z" fill="#64748b"></path>',
        "</marker>",
        "</defs>",
        '<g class="schema-edges">',
    ]
    for item in edge_paths:
        edge = item["edge"]
        tooltip = f"{edge['from_name']}.{edge['label']} ({edge['to_name']})"
        parts.append(
            f'<path class="schema-edge" d="{item["path"]}" '
            f'data-from="{html.escape(edge["from_name"], quote=True)}" '
            f'data-to="{html.escape(edge["to_name"], quote=True)}" '
            f'marker-end="url(#schema-arrow)">'
            f"<title>{html.escape(tooltip)}</title></path>"
        )
    parts.append("</g>")

    parts.append('<g class="schema-nodes">')
    ordered_nodes = sorted(
        layout.values(), key=lambda node: (node["cy"], node["cx"], node["name"])
    )
    for node in ordered_nodes:
        count = len(node["columns"])
        count_label = "1 column" if count == 1 else f"{count} columns"
        tooltip = node["description"] or node["name"]
        parts.append(
            f'<a class="schema-node {node["group"]}" '
            f'href="#{html.escape(node["anchor"], quote=True)}" '
            f'data-model="{html.escape(node["name"], quote=True)}">'
            f"<title>{html.escape(tooltip)}</title>"
            f'<rect class="node-rect" x="{node["x"]:.1f}" y="{node["y"]:.1f}" '
            f'width="{NODE_WIDTH:.0f}" height="{NODE_HEIGHT:.0f}" rx="12"></rect>'
            f'<text class="node-name" x="{node["cx"]:.1f}" y="{node["y"] + 25:.1f}" '
            f'text-anchor="middle">{html.escape(node["name"])}</text>'
            f'<text class="node-meta" x="{node["cx"]:.1f}" y="{node["y"] + 43:.1f}" '
            f'text-anchor="middle">{count_label}</text>'
            "</a>"
        )
    parts.append("</g>")

    parts.append('<g class="schema-edge-labels">')
    for item in edge_paths:
        edge = item["edge"]
        label = f"{edge['from_name']}.{edge['label']}"
        parts.append(
            f'<text class="schema-edge-label" '
            f'data-from="{html.escape(edge["from_name"], quote=True)}" '
            f'data-to="{html.escape(edge["to_name"], quote=True)}" '
            f'x="{item["label_x"]:.1f}" y="{item["label_y"]:.1f}" '
            f'text-anchor="middle">{html.escape(label)}</text>'
        )
    parts.append("</g>")
    parts.append("</svg>")
    return "".join(parts)


def _render_legend(nodes: dict[str, dict[str, Any]]) -> str:
    counts = Counter(node["group"] for node in nodes.values())
    items = []
    for key, label, _anchor, _ in GROUP_DEFS:
        count = counts.get(key, 0)
        if not count:
            continue
        items.append(
            f'<span class="legend-item">'
            f'<span class="legend-dot {key}"></span>'
            f"{html.escape(label)} ({count})</span>"
        )
    return "".join(items)


def _render_relationship_chips(
    outgoing: list[dict[str, Any]],
    incoming: list[dict[str, Any]],
) -> str:
    chips: list[str] = []
    for edge in outgoing:
        chips.append(
            '<span class="rel-chip">'
            '<span class="rel-arrow">→</span> '
            f'<a href="#model-{_safe_id(edge["to_name"]).lower()}">'
            f"{html.escape(edge['to_name'])}</a> "
            f"<code>{html.escape(edge['label'])}</code></span>"
        )
    for edge in incoming:
        chips.append(
            '<span class="rel-chip rel-chip-in">'
            '<span class="rel-arrow">←</span> '
            f'<a href="#model-{_safe_id(edge["from_name"]).lower()}">'
            f"{html.escape(edge['from_name'])}</a> "
            f"<code>{html.escape(edge['label'])}</code></span>"
        )
    if not chips:
        return ""
    return '<div class="rel-list">' + "".join(chips) + "</div>"


def _render_columns(columns: list[dict[str, Any]]) -> str:
    if not columns:
        return '<p class="empty-note">No documented columns yet.</p>'
    rows: list[str] = []
    for column in columns:
        badges: list[str] = []
        if column.get("is_primary_key"):
            badges.append('<span class="key-badge pk">PK</span>')
        if column.get("is_foreign_key"):
            badges.append('<span class="key-badge fk">FK</span>')
        badge_html = (" " + " ".join(badges)) if badges else ""
        data_type = str(column.get("data_type") or "—")
        description = str(column.get("description") or "—")
        rows.append(
            "<tr>"
            f"<td><code>{html.escape(str(column.get('name') or ''))}</code>"
            f"{badge_html}</td>"
            f"<td>{html.escape(data_type)}</td>"
            f"<td>{html.escape(description)}</td>"
            "</tr>"
        )
    body = "".join(rows)
    return (
        '<div class="table-wrap"><table class="columns-table">'
        "<thead><tr><th>Column</th><th>Type</th><th>Description</th></tr></thead>"
        f"<tbody>{body}</tbody></table></div>"
    )


def _render_card(
    node: dict[str, Any],
    outgoing: list[dict[str, Any]],
    incoming: list[dict[str, Any]],
) -> str:
    name = node["name"]
    description = node["description"] or "No description provided."
    columns = node["columns"]
    column_count = len(columns)
    column_label = "column" if column_count == 1 else "columns"
    relationships = _render_relationship_chips(outgoing, incoming)
    search_terms = [name, description]
    search_terms.extend(str(col.get("name") or "") for col in columns)
    search_terms.extend(str(col.get("description") or "") for col in columns)
    search_text = " ".join(search_terms).lower()
    docs_link = f"./index.html#!/model/{node['id']}"
    return (
        f'<article class="model-card" id="{html.escape(node["anchor"])}" '
        f'data-group="{node["group"]}" '
        f'data-search="{html.escape(search_text, quote=True)}">'
        '<div class="card-head">'
        f"<h3><code>{html.escape(name)}</code></h3>"
        f'<a class="docs-link" href="{html.escape(docs_link)}" '
        'target="_blank" rel="noopener" title="Open model in dbt docs">'
        "dbt docs ↗</a></div>"
        f'<p class="card-description">{html.escape(description)}</p>'
        f"{relationships}"
        f'<details class="columns"><summary>Columns ({column_count}) '
        f'<span class="summary-muted">{column_count} {column_label}</span>'
        "</summary>"
        f"{_render_columns(columns)}</details>"
        "</article>"
    )


def _render_model_sections(
    nodes: dict[str, dict[str, Any]], edges: list[dict[str, Any]]
) -> str:
    outgoing: dict[str, list[dict[str, Any]]] = defaultdict(list)
    incoming: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for edge in edges:
        outgoing[edge["from_id"]].append(edge)
        incoming[edge["to_id"]].append(edge)

    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for node in sorted(nodes.values(), key=lambda item: item["name"]):
        grouped[node["group"]].append(node)

    sections: list[str] = []
    for key, label, anchor, _ in GROUP_DEFS:
        group_nodes = grouped.get(key)
        if not group_nodes:
            continue
        cards = "".join(
            _render_card(node, outgoing[node["id"]], incoming[node["id"]])
            for node in group_nodes
        )
        sections.append(
            f'<section class="model-group" data-group="{key}" id="{anchor}">'
            '<div class="group-head">'
            f"<h2>{html.escape(label)}</h2>"
            f'<span class="group-count">{len(group_nodes)} '
            f"{'model' if len(group_nodes) == 1 else 'models'}</span>"
            "</div>"
            f'<div class="model-grid">{cards}</div>'
            "</section>"
        )
    return "".join(sections)


def _render_relationships_table(edges: list[dict[str, Any]]) -> str:
    if not edges:
        return '<p class="empty-note">No relationship tests declared yet.</p>'
    rows: list[str] = []
    for edge in edges:
        from_anchor = f"#model-{_safe_id(edge['from_name']).lower()}"
        to_anchor = f"#model-{_safe_id(edge['to_name']).lower()}"
        rows.append(
            "<tr>"
            f'<td><a href="{from_anchor}"><code>{html.escape(edge["from_name"])}</code></a></td>'
            f"<td><code>{html.escape(', '.join(edge['from_columns']) or '—')}</code></td>"
            f'<td><a href="{to_anchor}"><code>{html.escape(edge["to_name"])}</code></a></td>'
            f"<td><code>{html.escape(', '.join(edge['to_columns']) or '—')}</code></td>"
            f"<td>{html.escape(_cardinality_label(edge['cardinality']))}</td>"
            "</tr>"
        )
    return (
        '<div class="table-wrap"><table class="relationships-table">'
        "<thead><tr><th>From model</th><th>Column</th><th>To model</th>"
        "<th>Column</th><th>Cardinality</th></tr></thead>"
        f"<tbody>{''.join(rows)}</tbody></table></div>"
    )


def _render_stats(nodes: dict[str, dict[str, Any]], edges: list[dict[str, Any]]) -> str:
    counts = Counter(node["group"] for node in nodes.values())
    total_columns = sum(len(node["columns"]) for node in nodes.values())
    stats = [
        ("Models", len(nodes), "documented in dbt"),
        ("Dimensions", counts["dim"], "shared context"),
        ("Facts", counts["fact"], "measured observations"),
        ("Bridges", counts["bridge"], "many-to-many links"),
        ("Relationships", len(edges), "from dbt tests"),
        ("Columns", total_columns, "documented fields"),
    ]
    parts: list[str] = []
    for label, value, note in stats:
        parts.append(
            '<div class="stat-card">'
            f'<div class="stat-value">{value}</div>'
            f'<div class="stat-label">{html.escape(label)}</div>'
            f'<div class="stat-note">{html.escape(note)}</div>'
            "</div>"
        )
    return "".join(parts)


def _page_css() -> str:
    return """
:root {
  color-scheme: light dark;
  --bg: #f5f7fb;
  --surface: #ffffff;
  --surface-soft: #f8fafc;
  --text: #0f172a;
  --muted: #64748b;
  --border: #e2e8f0;
  --accent: #2563eb;
  --shadow: 0 8px 28px rgba(15, 23, 42, 0.07);
}
@media (prefers-color-scheme: dark) {
  :root {
    --bg: #0b1120;
    --surface: #111827;
    --surface-soft: #0f172a;
    --text: #f1f5f9;
    --muted: #94a3b8;
    --border: #263244;
    --accent: #60a5fa;
    --shadow: 0 8px 28px rgba(0, 0, 0, 0.25);
  }
}
* { box-sizing: border-box; }
body {
  margin: 0;
  background: var(--bg);
  color: var(--text);
  font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
  line-height: 1.55;
}
a { color: var(--accent); text-decoration: none; }
a:hover { text-decoration: underline; }
code {
  font-family: "SFMono-Regular", Consolas, "Liberation Mono", Menlo, monospace;
  font-size: 0.9em;
}
.hero {
  background: linear-gradient(135deg, #0f172a 0%, #1e3a8a 55%, #2563eb 100%);
  color: #f8fafc;
  padding: 2.6rem 1.5rem 2.4rem;
}
.hero-inner, main { max-width: 1280px; margin: 0 auto; }
.hero-inner { padding: 0 0.5rem; }
.eyebrow { text-transform: uppercase; letter-spacing: 0.12em; font-size: 0.72rem; color: #bfdbfe; font-weight: 700; }
.hero h1 { margin: 0.45rem 0 0.35rem; font-size: clamp(1.9rem, 4vw, 3rem); line-height: 1.1; }
.subtitle { max-width: 760px; margin: 0; color: #dbeafe; font-size: 1.02rem; }
.hero-links { display: flex; flex-wrap: wrap; gap: 0.65rem; margin-top: 1.35rem; }
.hero-links a {
  color: #eff6ff;
  border: 1px solid rgba(255,255,255,0.35);
  background: rgba(255,255,255,0.08);
  padding: 0.42rem 0.8rem;
  border-radius: 999px;
  font-size: 0.86rem;
  font-weight: 600;
  text-decoration: none;
}
.hero-links a:hover { background: rgba(255,255,255,0.18); }
main { padding: 1.5rem 1rem 4rem; }
.stats-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(145px, 1fr));
  gap: 0.85rem;
  margin-top: -2.5rem;
  position: relative;
  z-index: 1;
}
.stat-card {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 14px;
  padding: 1rem;
  box-shadow: var(--shadow);
}
.stat-value { font-size: 1.75rem; font-weight: 750; line-height: 1; color: var(--text); }
.stat-label { font-weight: 700; margin-top: 0.35rem; font-size: 0.92rem; }
.stat-note { color: var(--muted); font-size: 0.78rem; margin-top: 0.1rem; }
.panel {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 16px;
  box-shadow: var(--shadow);
  padding: 1.25rem;
  margin-top: 1.5rem;
}
.section-head { display: flex; flex-wrap: wrap; align-items: baseline; justify-content: space-between; gap: 0.5rem; margin-bottom: 0.85rem; }
.section-head h2 { margin: 0; font-size: 1.28rem; }
.hint { color: var(--muted); font-size: 0.84rem; }
.diagram-legend { display: flex; flex-wrap: wrap; gap: 0.85rem; margin-bottom: 0.75rem; color: var(--muted); font-size: 0.82rem; }
.legend-item { display: inline-flex; align-items: center; gap: 0.35rem; }
.legend-dot { width: 0.7rem; height: 0.7rem; border-radius: 3px; display: inline-block; border: 1px solid; }
.legend-dot.dim { background: #e8f1ff; border-color: #2563eb; }
.legend-dot.fact { background: #fff3e6; border-color: #ea580c; }
.legend-dot.bridge { background: #f3e8ff; border-color: #7c3aed; }
.legend-dot.other { background: #f1f5f9; border-color: #64748b; }
.diagram-scroll { overflow-x: auto; border: 1px solid #e2e8f0; border-radius: 12px; background: #ffffff; padding: 0.75rem; }
.schema-svg { display: block; width: 100%; height: auto; min-width: 780px; }
.schema-edge {
  fill: none;
  stroke: #64748b;
  stroke-width: 1.5;
  opacity: 0.62;
  transition: opacity 120ms ease, stroke 120ms ease, stroke-width 120ms ease;
}
.schema-edge.is-active { stroke: #2563eb; stroke-width: 2.5; opacity: 1; }
.schema-edge.is-dimmed { opacity: 0.1; }
.schema-node { cursor: pointer; outline: none; }
.schema-node .node-rect { stroke-width: 1.6; transition: stroke-width 120ms ease; }
.schema-node.dim .node-rect { fill: #e8f1ff; stroke: #2563eb; }
.schema-node.fact .node-rect { fill: #fff3e6; stroke: #ea580c; }
.schema-node.bridge .node-rect { fill: #f3e8ff; stroke: #7c3aed; }
.schema-node.other .node-rect { fill: #f1f5f9; stroke: #64748b; }
.schema-node:hover .node-rect, .schema-node:focus .node-rect, .schema-node.is-active .node-rect { stroke-width: 2.8; }
.schema-node.is-dimmed { opacity: 0.28; transition: opacity 120ms ease; }
.node-name { font-family: "SFMono-Regular", Consolas, "Liberation Mono", Menlo, monospace; font-size: 11.5px; font-weight: 700; fill: #0f172a; }
.node-meta { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; font-size: 10px; fill: #475569; }
.schema-edge-label {
  font-family: "SFMono-Regular", Consolas, "Liberation Mono", Menlo, monospace;
  font-size: 10.5px;
  font-weight: 650;
  fill: #0f172a;
  paint-order: stroke;
  stroke: #ffffff;
  stroke-width: 4px;
  stroke-linejoin: round;
  opacity: 0;
  pointer-events: none;
  transition: opacity 120ms ease;
}
.schema-edge-label.is-active { opacity: 1; }
.models-toolbar { display: flex; flex-wrap: wrap; align-items: center; gap: 0.75rem; margin: 1.75rem 0 0.5rem; }
.models-toolbar h2 { margin: 0 auto 0 0; font-size: 1.35rem; }
input#model-search {
  min-width: min(320px, 100%);
  flex: 1 1 260px;
  max-width: 420px;
  padding: 0.55rem 0.8rem;
  border-radius: 10px;
  border: 1px solid var(--border);
  background: var(--surface);
  color: var(--text);
  font-size: 0.92rem;
}
button.toggle-button {
  padding: 0.5rem 0.75rem;
  border-radius: 10px;
  border: 1px solid var(--border);
  background: var(--surface);
  color: var(--text);
  cursor: pointer;
  font-size: 0.85rem;
}
button.toggle-button:hover { border-color: var(--accent); }
.showing-count { color: var(--muted); font-size: 0.85rem; }
.model-group { margin-top: 1.25rem; }
.group-head { display: flex; align-items: baseline; gap: 0.6rem; margin-bottom: 0.6rem; }
.group-head h2 { margin: 0; font-size: 1.15rem; }
.group-count { color: var(--muted); font-size: 0.84rem; }
.model-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(340px, 1fr)); gap: 0.9rem; }
.model-card {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 14px;
  padding: 1rem;
  box-shadow: var(--shadow);
  display: flex;
  flex-direction: column;
  gap: 0.6rem;
  scroll-margin-top: 1rem;
}
.model-card.is-hidden { display: none; }
.card-head { display: flex; align-items: flex-start; justify-content: space-between; gap: 0.5rem; }
.card-head h3 { margin: 0; font-size: 1rem; overflow-wrap: anywhere; }
.docs-link { font-size: 0.74rem; white-space: nowrap; border: 1px solid var(--border); border-radius: 999px; padding: 0.22rem 0.55rem; }
.card-description { margin: 0; color: var(--muted); font-size: 0.87rem; }
.rel-list { display: flex; flex-wrap: wrap; gap: 0.35rem; }
.rel-chip {
  display: inline-flex;
  align-items: center;
  gap: 0.25rem;
  padding: 0.24rem 0.5rem;
  border-radius: 999px;
  background: var(--surface-soft);
  border: 1px solid var(--border);
  font-size: 0.74rem;
}
.rel-chip-in { border-style: dashed; }
.rel-arrow { color: var(--muted); font-weight: 700; }
details.columns { border-top: 1px dashed var(--border); padding-top: 0.55rem; }
details.columns summary { cursor: pointer; font-size: 0.84rem; font-weight: 650; }
.summary-muted { color: var(--muted); font-weight: 400; margin-left: 0.35rem; }
.table-wrap { overflow-x: auto; margin-top: 0.55rem; }
table { border-collapse: collapse; width: 100%; font-size: 0.8rem; }
th, td { text-align: left; padding: 0.42rem 0.5rem; border-bottom: 1px solid var(--border); vertical-align: top; }
th { color: var(--muted); text-transform: uppercase; letter-spacing: 0.04em; font-size: 0.68rem; }
tbody tr:last-child td { border-bottom: none; }
.columns-table td:nth-child(2) { white-space: nowrap; color: var(--muted); }
.key-badge { display: inline-block; font-size: 0.6rem; font-weight: 700; padding: 0.05rem 0.3rem; border-radius: 4px; margin-left: 0.25rem; }
.key-badge.pk { background: #dbeafe; color: #1d4ed8; }
.key-badge.fk { background: #fef3c7; color: #92400e; }
.empty-note { color: var(--muted); font-size: 0.85rem; margin: 0.25rem 0; }
.relationships-panel { margin-top: 1.75rem; }
.no-results { display: none; color: var(--muted); padding: 1rem 0; }
.page-footer { color: var(--muted); font-size: 0.78rem; margin-top: 1.5rem; text-align: center; }
@media (max-width: 640px) {
  .hero { padding: 1.8rem 1rem; }
  main { padding: 1rem 0.75rem 3rem; }
  .model-grid { grid-template-columns: 1fr; }
  .stats-grid { margin-top: -1.5rem; }
}
@media print {
  .hero-links, .models-toolbar input, .models-toolbar button { display: none; }
  .panel, .model-card, .stat-card { box-shadow: none; }
}
"""


def _page_js() -> str:
    return """
(function () {
  var input = document.getElementById("model-search");
  var cards = Array.prototype.slice.call(document.querySelectorAll(".model-card"));
  var groups = Array.prototype.slice.call(document.querySelectorAll(".model-group"));
  var countEl = document.getElementById("showing-count");
  var noResults = document.getElementById("no-results");
  var toggle = document.getElementById("toggle-columns");
  var total = cards.length;

  function updateCount() {
    var visible = cards.filter(function (card) {
      return !card.classList.contains("is-hidden");
    }).length;
    if (countEl) {
      countEl.textContent = "Showing " + visible + " of " + total + " models";
    }
    if (noResults) {
      noResults.style.display = visible === 0 ? "block" : "none";
    }
    groups.forEach(function (group) {
      var hasVisible = group.querySelector(".model-card:not(.is-hidden)");
      group.style.display = hasVisible ? "" : "none";
    });
  }

  function applyFilter() {
    var query = (input && input.value ? input.value : "").trim().toLowerCase();
    cards.forEach(function (card) {
      var haystack = card.getAttribute("data-search") || "";
      card.classList.toggle("is-hidden", query !== "" && haystack.indexOf(query) === -1);
    });
    updateCount();
  }

  if (input) {
    input.addEventListener("input", applyFilter);
  }

  if (toggle) {
    toggle.addEventListener("click", function () {
      var details = Array.prototype.slice.call(document.querySelectorAll("details.columns"));
      var anyClosed = details.some(function (item) { return !item.open; });
      details.forEach(function (item) { item.open = anyClosed; });
      toggle.textContent = anyClosed ? "Collapse all columns" : "Expand all columns";
    });
  }

  var svg = document.querySelector(".schema-svg");
  if (svg) {
    var nodes = Array.prototype.slice.call(svg.querySelectorAll(".schema-node"));
    var edges = Array.prototype.slice.call(svg.querySelectorAll(".schema-edge"));
    var labels = Array.prototype.slice.call(svg.querySelectorAll(".schema-edge-label"));

    function clearActive() {
      svg.classList.remove("has-active");
      nodes.forEach(function (node) {
        node.classList.remove("is-active", "is-dimmed");
      });
      edges.forEach(function (edge) {
        edge.classList.remove("is-active", "is-dimmed");
      });
      labels.forEach(function (label) {
        label.classList.remove("is-active");
      });
    }

    function activate(model) {
      var neighbors = {};
      neighbors[model] = true;
      edges.forEach(function (edge) {
        if (edge.dataset.from === model || edge.dataset.to === model) {
          neighbors[edge.dataset.from] = true;
          neighbors[edge.dataset.to] = true;
        }
      });
      svg.classList.add("has-active");
      nodes.forEach(function (node) {
        node.classList.toggle("is-active", node.dataset.model === model);
        node.classList.toggle("is-dimmed", !neighbors[node.dataset.model]);
      });
      edges.forEach(function (edge) {
        var connected = edge.dataset.from === model || edge.dataset.to === model;
        edge.classList.toggle("is-active", connected);
        edge.classList.toggle("is-dimmed", !connected);
      });
      labels.forEach(function (label) {
        var connected = label.dataset.from === model || label.dataset.to === model;
        label.classList.toggle("is-active", connected);
      });
    }

    nodes.forEach(function (node) {
      var model = node.dataset.model;
      node.addEventListener("mouseenter", function () { activate(model); });
      node.addEventListener("mouseleave", clearActive);
      node.addEventListener("focus", function () { activate(model); });
      node.addEventListener("blur", clearActive);
      node.addEventListener("click", function () {
        var href = node.getAttribute("href") || "";
        var target = href ? document.querySelector(href) : null;
        if (target) {
          var details = target.querySelector("details");
          if (details) { details.open = true; }
        }
      });
    });
  }

  updateCount();
})();
"""


def build_page(
    erd: dict[str, Any],
    manifest: dict[str, Any],
    dbterd_version: str = "unknown",
) -> str:
    """Build the complete standalone HTML page from dbterd and manifest data."""
    nodes, edges = _normalize(erd, manifest)
    diagram_html = _render_svg_diagram(nodes, edges)
    manifest_generated = str(manifest.get("metadata", {}).get("generated_at", ""))
    version_note = (
        f"dbterd {html.escape(dbterd_version)}"
        if dbterd_version and dbterd_version != "unknown"
        else "dbterd"
    )
    footer_detail = (
        f" Generated from dbt manifest ({html.escape(manifest_generated)})"
        f" using {version_note}."
        if manifest_generated
        else f" Generated using {version_note}."
    )
    relationship_count = len(edges)
    relationship_plural = "" if relationship_count == 1 else "s"
    return f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Star schema · French Towns Lakehouse</title>
  <meta name="description" content="Auto-generated star schema reference for the French Towns Lakehouse.">
  <link rel="icon" href="../favicon.svg" type="image/svg+xml">
  <style>{_page_css()}</style>
</head>
<body>
  <header class="hero">
    <div class="hero-inner">
      <div class="eyebrow">French Towns Lakehouse · Generated reference</div>
      <h1>Star schema</h1>
      <p class="subtitle">Auto-generated from the dbt manifest and relationship tests. Regenerated automatically whenever dbt docs are rebuilt.</p>
      <nav class="hero-links" aria-label="Related links">
        <a href="../technical-notes/data-model/">← Data model notes</a>
        <a href="../technical-notes/">Technical Notes</a>
        <a href="./">dbt docs</a>
        <a href="https://github.com/enarroied/french_towns_lakehouse" target="_blank" rel="noopener">GitHub</a>
      </nav>
    </div>
  </header>
  <main>
    <section class="stats-grid" aria-label="Model summary">
      {_render_stats(nodes, edges)}
    </section>
    <section class="panel diagram-panel" aria-label="Star schema diagram">
      <div class="section-head">
        <h2>Entity relationships</h2>
        <span class="hint">Hover or focus a model to highlight its relationships and join columns. Click to jump to its details.</span>
      </div>
      <div class="diagram-legend">{_render_legend(nodes)}</div>
      <div class="diagram-scroll">
        {diagram_html}
      </div>
    </section>
    <div class="models-toolbar">
      <h2>Models</h2>
      <input id="model-search" type="search" placeholder="Filter models or columns…" aria-label="Filter models">
      <button id="toggle-columns" class="toggle-button" type="button">Expand all columns</button>
      <span id="showing-count" class="showing-count"></span>
    </div>
    <p id="no-results" class="no-results">No models match this filter.</p>
    {_render_model_sections(nodes, edges)}
    <section class="panel relationships-panel" aria-label="Relationship list">
      <div class="section-head">
        <h2>Relationship tests</h2>
        <span class="hint">{relationship_count} declared relationship{relationship_plural}</span>
      </div>
      {_render_relationships_table(edges)}
    </section>
    <p class="page-footer">Generated by <code>scripts/render_star_schema_page.py</code>.{footer_detail}</p>
  </main>
  <script>{_page_js()}</script>
</body>
</html>
"""


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--erd", type=Path, required=True, help="dbterd JSON output")
    parser.add_argument(
        "--manifest", type=Path, required=True, help="dbt manifest.json"
    )
    parser.add_argument("--output", type=Path, required=True, help="HTML output path")
    parser.add_argument("--dbterd-version", default="", help="dbterd version label")
    args = parser.parse_args(argv)

    erd = json.loads(args.erd.read_text())
    manifest = json.loads(args.manifest.read_text())
    output_html = build_page(erd, manifest, args.dbterd_version)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(output_html)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
