"""Render a polished star-schema reference page from dbt + dbterd artifacts.

The relationship extraction and model/column metadata come from ``dbterd`` JSON
output generated from dbt's ``manifest.json``. This module presents that data as
a standard Mermaid ER diagram (key/join columns + focus views) with detail cards,
published under ``/docs/star-schema.html``.
"""

from __future__ import annotations

import argparse
import html
import json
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

TYPE_ALIASES = {
    "character varying": "varchar",
    "character": "char",
    "double precision": "double",
    "timestamp without time zone": "timestamp",
    "timestamp with time zone": "timestamp",
    "time without time zone": "time",
    "time with time zone": "time",
    "bit varying": "varbit",
}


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


def _normalize_type(data_type: str | None) -> str:
    raw = (data_type or "unknown").strip().lower()
    base = raw.split("(", 1)[0].strip()
    base = TYPE_ALIASES.get(base, base)
    safe = re.sub(r"[^a-z0-9_]", "_", base.replace(" ", "_"))
    return safe or "unknown"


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


def _key_columns(
    nodes: dict[str, dict[str, Any]],
    edges: list[dict[str, Any]],
    manifest: dict[str, Any],
) -> dict[str, list[dict[str, Any]]]:
    """Select key/join columns shown in ER entity tables."""
    join_columns: dict[str, set[str]] = defaultdict(set)
    pk_columns: dict[str, set[str]] = defaultdict(set)
    fk_columns: dict[str, set[str]] = defaultdict(set)

    for edge in edges:
        join_columns[edge["from_id"]].update(edge["from_columns"])
        join_columns[edge["to_id"]].update(edge["to_columns"])
        fk_columns[edge["from_id"]].update(edge["from_columns"])

    for unique_id, node in nodes.items():
        for column in node["columns"]:
            name = str(column.get("name") or "")
            if not name:
                continue
            if column.get("is_primary_key"):
                pk_columns[unique_id].add(name)
            if column.get("is_foreign_key"):
                fk_columns[unique_id].add(name)
        manifest_node = manifest.get("nodes", {}).get(unique_id, {})
        primary_key = manifest_node.get("primary_key") or []
        if isinstance(primary_key, str):
            primary_key = [primary_key]
        pk_columns[unique_id].update(str(name) for name in primary_key)

    selected: dict[str, list[dict[str, Any]]] = {}
    for unique_id, node in nodes.items():
        key_names = (
            pk_columns[unique_id] | fk_columns[unique_id] | join_columns[unique_id]
        )
        columns: list[dict[str, Any]] = []
        for column in node["columns"]:
            name = str(column.get("name") or "")
            if not name or name == "unknown":
                continue
            if name not in key_names:
                continue
            columns.append(
                {
                    "name": name,
                    "type": _normalize_type(str(column.get("data_type") or "")),
                    "pk": name in pk_columns[unique_id],
                    "fk": name in fk_columns[unique_id],
                }
            )
        selected[unique_id] = columns
    return selected


def _relationship_syntax(edge: dict[str, Any]) -> str:
    parent = _safe_id(edge["to_name"])
    child = _safe_id(edge["from_name"])
    cardinality = edge.get("cardinality") or "n1"
    connector = "||--o{" if cardinality == "n1" else "||--||"
    label = edge["label"].replace('"', "'")
    return f'  {parent} {connector} {child} : "{label}"'


def _build_er_syntax(
    model_ids: set[str],
    nodes: dict[str, dict[str, Any]],
    edges: list[dict[str, Any]],
    key_columns: dict[str, list[dict[str, Any]]],
) -> str:
    ordered_groups = {key: index for index, (key, *_rest) in enumerate(GROUP_DEFS)}
    selected_nodes = sorted(
        (nodes[model_id] for model_id in model_ids if model_id in nodes),
        key=lambda node: (ordered_groups.get(node["group"], 99), node["name"]),
    )
    lines = ["erDiagram"]
    for node in selected_nodes:
        entity = _safe_id(node["name"])
        columns = key_columns.get(node["id"], [])
        if not columns:
            lines.append(f"  {entity} {{")
            lines.append("  }")
            continue
        lines.append(f"  {entity} {{")
        for column in columns:
            keys = []
            if column["pk"]:
                keys.append("PK")
            if column["fk"]:
                keys.append("FK")
            suffix = f" {', '.join(keys)}" if keys else ""
            lines.append(f"    {column['type']} {_safe_id(column['name'])}{suffix}")
        lines.append("  }")
    selected_edges = [
        edge
        for edge in edges
        if edge["from_id"] in model_ids and edge["to_id"] in model_ids
    ]
    for edge in selected_edges:
        lines.append(_relationship_syntax(edge))
    return "\n".join(lines)


def _build_er_views(
    nodes: dict[str, dict[str, Any]],
    edges: list[dict[str, Any]],
    manifest: dict[str, Any],
) -> tuple[dict[str, dict[str, Any]], dict[str, list[dict[str, Any]]]]:
    key_columns = _key_columns(nodes, edges, manifest)
    all_ids = set(nodes)
    views: dict[str, dict[str, Any]] = {
        "all": {
            "label": "All models",
            "group": "all",
            "models": len(all_ids),
            "relationships": len(edges),
            "syntax": _build_er_syntax(all_ids, nodes, edges, key_columns),
        }
    }

    focus_candidates = sorted(
        (node for node in nodes.values() if node["group"] in {"fact", "bridge"}),
        key=lambda node: (node["group"] != "fact", node["name"]),
    )
    for node in focus_candidates:
        neighbor_ids = {node["id"]}
        for edge in edges:
            if edge["from_id"] == node["id"]:
                neighbor_ids.add(edge["to_id"])
            elif edge["to_id"] == node["id"]:
                neighbor_ids.add(edge["from_id"])
        subset_edges = [
            edge
            for edge in edges
            if edge["from_id"] in neighbor_ids and edge["to_id"] in neighbor_ids
        ]
        linked = len(neighbor_ids) - 1
        linked_label = (
            f"{linked} linked model" if linked == 1 else f"{linked} linked models"
        )
        views[node["name"]] = {
            "label": f"{node['name']} · {linked_label}",
            "group": node["group"],
            "models": len(neighbor_ids),
            "relationships": len(subset_edges),
            "syntax": _build_er_syntax(neighbor_ids, nodes, subset_edges, key_columns),
        }
    return views, key_columns


def _default_er_view(views: dict[str, dict[str, Any]]) -> str:
    candidates = [(key, view) for key, view in views.items() if key != "all"]
    if not candidates:
        return "all"
    key, _view = max(
        candidates,
        key=lambda item: (
            item[1]["relationships"],
            item[1]["models"],
            item[1]["group"] == "fact",
            item[0],
        ),
    )
    return key


def _render_focus_select(views: dict[str, dict[str, Any]], default_key: str) -> str:
    selected_all = " selected" if default_key == "all" else ""
    options = [
        f'<option value="all"{selected_all}>All models (overview)</option>',
    ]
    facts = [(key, view) for key, view in views.items() if view["group"] == "fact"]
    bridges = [(key, view) for key, view in views.items() if view["group"] == "bridge"]
    if facts:
        options.append('<optgroup label="Fact stars">')
        for key, view in facts:
            selected = " selected" if key == default_key else ""
            options.append(
                f'<option value="{html.escape(key, quote=True)}"{selected}>'
                f"{html.escape(view['label'])}</option>"
            )
        options.append("</optgroup>")
    if bridges:
        options.append('<optgroup label="Bridge stars">')
        for key, view in bridges:
            selected = " selected" if key == default_key else ""
            options.append(
                f'<option value="{html.escape(key, quote=True)}"{selected}>'
                f"{html.escape(view['label'])}</option>"
            )
        options.append("</optgroup>")
    return "".join(options)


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
.section-head { display: flex; flex-wrap: wrap; align-items: baseline; justify-content: space-between; gap: 0.75rem; margin-bottom: 0.85rem; }
.section-head h2 { margin: 0; font-size: 1.28rem; }
.hint { color: var(--muted); font-size: 0.84rem; }
.focus-control { display: flex; align-items: center; gap: 0.45rem; color: var(--muted); font-size: 0.8rem; font-weight: 650; }
select#erd-focus {
  padding: 0.42rem 0.55rem;
  border-radius: 8px;
  border: 1px solid var(--border);
  background: var(--surface);
  color: var(--text);
  font-size: 0.82rem;
  max-width: 280px;
}
.diagram-toolbar { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 0.6rem; margin-bottom: 0.6rem; }
.diagram-meta { display: flex; flex-wrap: wrap; align-items: center; gap: 0.5rem; }
.diagram-pill { font-size: 0.76rem; font-weight: 700; background: var(--surface-soft); border: 1px solid var(--border); padding: 0.22rem 0.55rem; border-radius: 999px; }
.diagram-count { color: var(--muted); font-size: 0.8rem; }
.zoom-controls { display: flex; align-items: center; gap: 0.3rem; }
.zoom-controls button {
  border: 1px solid var(--border);
  background: var(--surface);
  color: var(--text);
  border-radius: 8px;
  padding: 0.35rem 0.55rem;
  cursor: pointer;
  font-size: 0.8rem;
}
.zoom-controls button:hover { border-color: var(--accent); }
#zoom-level { min-width: 3.2rem; text-align: center; color: var(--muted); font-size: 0.78rem; }
.diagram-scroll {
  overflow: auto;
  max-height: 700px;
  border: 1px solid #e2e8f0;
  border-radius: 12px;
  background: #ffffff;
  padding: 1rem;
  cursor: grab;
}
.diagram-scroll.dragging { cursor: grabbing; user-select: none; }
.erd-diagram { display: inline-block; min-width: 100%; text-align: center; }
.erd-diagram svg { display: block; margin: 0 auto; max-width: none !important; }
.diagram-error { color: #b45309; background: #fffbeb; border: 1px solid #fde68a; padding: 0.75rem; border-radius: 10px; margin: 0.75rem 0 0; }
.diagram-note { color: var(--muted); font-size: 0.78rem; margin: 0.6rem 0 0; }
.diagram-panel:fullscreen { display: flex; flex-direction: column; background: var(--surface); padding: 1rem 1.25rem; }
.diagram-panel:fullscreen .diagram-scroll { flex: 1; max-height: none; }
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
  .hero-links, .models-toolbar input, .models-toolbar button, .zoom-controls, .focus-control { display: none; }
  .panel, .model-card, .stat-card { box-shadow: none; }
  .diagram-scroll { max-height: none; }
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

  var views = typeof ER_VIEWS !== "undefined" ? ER_VIEWS : {};
  var focusSelect = document.getElementById("erd-focus");
  var diagramEl = document.getElementById("erd-diagram");
  var viewport = document.getElementById("erd-viewport");
  var panel = document.getElementById("erd-panel");
  var errorEl = document.getElementById("erd-error");
  var zoomLabel = document.getElementById("zoom-level");
  var viewLabel = document.getElementById("erd-view-label");
  var viewCount = document.getElementById("erd-view-count");
  var zoom = 1;
  var renderSeq = 0;
  var renderToken = 0;

  function getSvg() {
    return diagramEl ? diagramEl.querySelector("svg") : null;
  }

  function updateMeta(view) {
    if (viewLabel) { viewLabel.textContent = view.label; }
    if (viewCount) {
      var modelLabel = view.models === 1 ? "model" : "models";
      var relLabel = view.relationships === 1 ? "relationship" : "relationships";
      viewCount.textContent = view.models + " " + modelLabel + " · " +
        view.relationships + " " + relLabel;
    }
  }

  function applyZoom() {
    var svg = getSvg();
    if (!svg) { return; }
    var box = svg.viewBox && svg.viewBox.baseVal;
    var width = box && box.width ? box.width : svg.getBoundingClientRect().width;
    var height = box && box.height ? box.height : svg.getBoundingClientRect().height;
    if (!width || !height) { return; }
    svg.style.width = Math.max(220, width * zoom) + "px";
    svg.style.height = Math.max(120, height * zoom) + "px";
    svg.style.maxWidth = "none";
    if (zoomLabel) { zoomLabel.textContent = Math.round(zoom * 100) + "%"; }
  }

  function setZoom(next) {
    zoom = Math.min(3, Math.max(0.25, next));
    applyZoom();
  }

  function fitZoom() {
    var svg = getSvg();
    if (!svg || !viewport) { return; }
    var box = svg.viewBox && svg.viewBox.baseVal;
    var width = box && box.width ? box.width : svg.getBoundingClientRect().width;
    var available = Math.max(280, viewport.clientWidth - 32);
    if (width > 0) {
      zoom = Math.min(1.15, Math.max(0.25, available / width));
    } else {
      zoom = 1;
    }
    applyZoom();
    viewport.scrollLeft = 0;
    viewport.scrollTop = 0;
  }

  function showDiagramError(message) {
    if (errorEl) {
      errorEl.textContent = message;
      errorEl.hidden = false;
    }
  }

  function updateHash(key) {
    try {
      var defaultView = typeof DEFAULT_ER_VIEW !== "undefined" ? DEFAULT_ER_VIEW : "all";
      var hash = key === defaultView ? "" : "#focus=" + encodeURIComponent(key);
      window.history.replaceState(null, "", window.location.pathname + window.location.search + hash);
    } catch (_err) {
      /* Ignore history restrictions (e.g. file:// preview). */
    }
  }

  async function renderView(key) {
    if (!views[key]) { key = "all"; }
    var view = views[key];
    if (focusSelect) { focusSelect.value = key; }
    updateHash(key);
    updateMeta(view);
    if (!diagramEl) { return; }
    if (!window.mermaid) {
      showDiagramError("The Mermaid renderer could not be loaded. The model cards and relationship table below contain the same information.");
      return;
    }
    var token = ++renderToken;
    try {
      var result = await window.mermaid.render("erd-svg-" + (++renderSeq), view.syntax);
      if (token !== renderToken) { return; }
      diagramEl.innerHTML = typeof result === "string" ? result : result.svg;
      if (errorEl) { errorEl.hidden = true; }
      var svg = getSvg();
      if (svg) {
        svg.removeAttribute("height");
        svg.style.maxWidth = "none";
      }
      fitZoom();
    } catch (err) {
      if (token === renderToken) {
        showDiagramError("Unable to render this ER view: " + (err && err.message ? err.message : "unknown error"));
      }
    }
  }

  if (window.mermaid) {
    window.mermaid.initialize({
      startOnLoad: false,
      securityLevel: "loose",
      theme: "base",
      themeVariables: {
        fontFamily: "-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif",
        primaryColor: "#eff6ff",
        primaryBorderColor: "#2563eb",
        primaryTextColor: "#0f172a",
        lineColor: "#64748b",
        secondaryColor: "#fff7ed",
        tertiaryColor: "#f8fafc"
      },
      er: { useMaxWidth: false }
    });
  }

  if (focusSelect) {
    focusSelect.addEventListener("change", function () {
      renderView(focusSelect.value);
    });
  }

  var zoomIn = document.getElementById("zoom-in");
  var zoomOut = document.getElementById("zoom-out");
  var zoomFit = document.getElementById("zoom-fit");
  var fullscreenBtn = document.getElementById("fullscreen");
  if (zoomIn) { zoomIn.addEventListener("click", function () { setZoom(zoom + 0.15); }); }
  if (zoomOut) { zoomOut.addEventListener("click", function () { setZoom(zoom - 0.15); }); }
  if (zoomFit) { zoomFit.addEventListener("click", fitZoom); }
  if (fullscreenBtn && panel) {
    fullscreenBtn.addEventListener("click", function () {
      if (document.fullscreenElement) {
        document.exitFullscreen();
      } else if (panel.requestFullscreen) {
        panel.requestFullscreen();
      }
    });
    document.addEventListener("fullscreenchange", function () {
      fullscreenBtn.textContent = document.fullscreenElement ? "Exit fullscreen" : "Fullscreen";
      window.setTimeout(fitZoom, 100);
    });
  }

  if (viewport) {
    var dragging = false;
    var dragStartX = 0;
    var dragStartY = 0;
    var dragScrollLeft = 0;
    var dragScrollTop = 0;
    viewport.addEventListener("pointerdown", function (event) {
      if (event.button !== 0) { return; }
      dragging = true;
      viewport.classList.add("dragging");
      dragStartX = event.clientX;
      dragStartY = event.clientY;
      dragScrollLeft = viewport.scrollLeft;
      dragScrollTop = viewport.scrollTop;
      try { viewport.setPointerCapture(event.pointerId); } catch (_err) {}
    });
    viewport.addEventListener("pointermove", function (event) {
      if (!dragging) { return; }
      viewport.scrollLeft = dragScrollLeft - (event.clientX - dragStartX);
      viewport.scrollTop = dragScrollTop - (event.clientY - dragStartY);
    });
    var endDrag = function (event) {
      if (!dragging) { return; }
      dragging = false;
      viewport.classList.remove("dragging");
      try { viewport.releasePointerCapture(event.pointerId); } catch (_err) {}
    };
    viewport.addEventListener("pointerup", endDrag);
    viewport.addEventListener("pointercancel", endDrag);
  }

  var defaultView = typeof DEFAULT_ER_VIEW !== "undefined" ? DEFAULT_ER_VIEW : "all";
  var initialView = views[defaultView] ? defaultView : "all";
  if (window.location.hash.indexOf("#focus=") === 0) {
    var requested = decodeURIComponent(window.location.hash.slice("#focus=".length));
    if (views[requested]) { initialView = requested; }
  }
  if (focusSelect) { focusSelect.value = initialView; }
  if (diagramEl) { renderView(initialView); }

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
    views, _key_columns = _build_er_views(nodes, edges, manifest)
    views_json = json.dumps(views).replace("</", "<\\/")
    default_view = _default_er_view(views)
    default_view_json = json.dumps(default_view).replace("</", "<\\/")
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
    <section class="panel diagram-panel" id="erd-panel" aria-label="Star schema diagram">
      <div class="section-head">
        <div>
          <h2>Entity-relationship diagram</h2>
          <span class="hint">Key and join columns only; full columns are in the model cards below.</span>
        </div>
        <label class="focus-control" for="erd-focus">Focus
          <select id="erd-focus">{_render_focus_select(views, default_view)}</select>
        </label>
      </div>
      <div class="diagram-toolbar">
        <div class="diagram-meta">
          <span class="diagram-pill" id="erd-view-label">{html.escape(views[default_view]["label"])}</span>
          <span class="diagram-count" id="erd-view-count">{views[default_view]["models"]} models · {views[default_view]["relationships"]} relationships</span>
        </div>
        <div class="zoom-controls" role="group" aria-label="Diagram zoom controls">
          <button type="button" id="zoom-out" aria-label="Zoom out">−</button>
          <span id="zoom-level" aria-live="polite">100%</span>
          <button type="button" id="zoom-in" aria-label="Zoom in">+</button>
          <button type="button" id="zoom-fit">Fit</button>
          <button type="button" id="fullscreen">Fullscreen</button>
        </div>
      </div>
      <div class="diagram-scroll" id="erd-viewport">
        <div class="erd-diagram" id="erd-diagram"></div>
      </div>
      <p class="diagram-error" id="erd-error" hidden></p>
      <p class="diagram-note">Standard crow's-foot ER view rendered from dbt relationship tests. Opens on the most connected fact star; choose <strong>All models</strong> for the full overview or another star, drag to pan, and use the zoom controls. Add a <code>relationships</code> test to add a new edge automatically.</p>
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
  <script src="./mermaid.min.js"></script>
  <script>const ER_VIEWS = {views_json}; const DEFAULT_ER_VIEW = {default_view_json};</script>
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
