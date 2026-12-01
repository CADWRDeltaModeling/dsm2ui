# -*- coding: utf-8 -*-
"""Interactive dashboard of DSM2 channels and nodes driven by a hydro echo file."""
import base64
import functools
import html
import json
import logging
import math
import os
import pathlib
import re
import urllib.parse

import click
import geopandas as gpd
import pandas as pd
import panel as pn
from bokeh.events import MouseMove
from bokeh.models import (
    BoxZoomTool, ColumnDataSource, CustomJS, Div, HoverTool, Menu,
    PanTool, Range1d, TapTool, WheelZoomTool,
)
from bokeh.plotting import figure
from pydsm.analysis.dsm2study import load_echo_file
from shapely.geometry import LineString

from dsm2ui.bc_popup import BCPopup
from dsm2ui.gate_popup import GatePopup
from dsm2ui.oprule_parse import parse_rules, summarise_ext_flow, summarise_gate
from dsm2ui.oprule_view import RuleSection
from dsm2ui.reservoir_popup import ReservoirPopup
from dsm2ui.xsection_popup import POPUP_WIDTH, XSectionPopup, make_collapsible

_GIS_DIR = pathlib.Path(__file__).parent / "dsm2gis"
_DEFAULT_CHANNEL_GEO = str(_GIS_DIR / "dsm2_channels_centerlines_9_3.geojson")
_DEFAULT_NODE_GEO = str(_GIS_DIR / "dsm2_nodes_9_3.geojson")
_DEFAULT_RES_GEO = str(_GIS_DIR / "dsm2_reservoirs_9_3.geojson")
_DEFAULT_RESCONN_GEO = str(_GIS_DIR / "dsm2_reserviors_connections_9_3.geojson")
# GeoJSON reservoir id -> DSM2 reservoir name (the names differ, e.g. "CCF" is clifton_court).
_RESERVOIR_IDS = {
    "Liberty Island": "liberty", "Mldrd": "mildred", "DscBy": "discovery_bay", "TuleR": "tule_red",
    "LFT": "little_franks_tract", "Franks Tract": "franks_tract", "Dckr": "decker_island",
    "CCF": "clifton_court", "YF": "yolo_flyway",
}
_TILES = "Esri.WorldTopoMap"


def _line_coords(geom):
    """Flatten a LineString or MultiLineString into one coordinate list."""
    parts = geom.geoms if hasattr(geom, "geoms") else [geom]
    return [c for part in parts for c in part.coords]


_BLUE = "#1a73e8"
_CHANNEL_COLOR = "#f5c518"
_NODE_COLOR = "#5fa83a"
_SELECT_COLOR = "#e02020"
_DIFF_COLOR = "#e02020"
_DIFF_EDGE = "#9b1111"
_MISSING_COLOR = "#9e9e9e"
_BOUNDARY_COLOR = "#7b2cbf"
_XS_GREEN = "#2e9e2e"
_SOURCE_DICU = "#b4b8bd"
_SOURCE_OTHER = "#4a4f55"
_PIN_SVG = (
    "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 36 52'>"
    "<path d='M18 1.5C9 1.5 2 8.4 2 17c0 12 16 33.5 16 33.5S34 29 34 17C34 8.4 27 1.5 18 1.5z' "
    "fill='#b5179e' stroke='#7a0f6b' stroke-width='2'/><circle cx='18' cy='17' r='7.5' fill='white'/></svg>"
)
_PIN_URL = "data:image/svg+xml;base64," + base64.b64encode(_PIN_SVG.encode()).decode()
_PIN_RED_URL = "data:image/svg+xml;base64," + base64.b64encode(
    _PIN_SVG.replace("#b5179e", _DIFF_COLOR).replace("#7a0f6b", _DIFF_EDGE).encode()
).decode()

_GATE_SVG = (
    "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 170 106'><g fill='#2f5fb3'>"
    "<rect x='8' y='2' width='17' height='76' rx='2'/><rect x='145' y='2' width='17' height='76' rx='2'/>"
    "<rect x='25' y='8' width='120' height='10'/></g>"
    "<rect x='34' y='22' width='102' height='48' fill='white' stroke='#2f5fb3' stroke-width='5'/>"
    "<path d='M36 36L50 24M54 36L68 24M72 36L86 24M90 36L104 24M108 36L122 24M126 36L136 28' "
    "stroke='#2f5fb3' stroke-width='4' fill='none'/>"
    "<path d='M34 38H136M68 38V70M102 38V70M34 54H136' stroke='#2f5fb3' stroke-width='3.5' fill='none'/>"
    "<path d='M2 78q21-14 42 0t42 0t42 0t42 0M2 94q21-14 42 0t42 0t42 0t42 0' "
    "stroke='#2f5fb3' stroke-width='9' fill='none' stroke-linecap='round'/></svg>"
)
_GATE_URL = "data:image/svg+xml;base64," + base64.b64encode(_GATE_SVG.encode()).decode()
_GATE_RED_URL = "data:image/svg+xml;base64," + base64.b64encode(_GATE_SVG.replace("#2f5fb3", _DIFF_COLOR).encode()).decode()

_RESERVOIR_COLOR = "#1f78b4"
_WQ_COLOR = "#7f7f7f"

_CONTEXT_MENU_JS = """
const reg = (window.__dsm2ctx = window.__dsm2ctx || {});
if (reg[p.id]) return;
const view = Bokeh.index.find_one(p);
if (!view) return;
reg[p.id] = true;
const menu = document.createElement('div');
Object.assign(menu.style, {
  position: 'fixed', display: 'none', zIndex: 10000, background: 'white', padding: '4px 0',
  borderRadius: '8px', boxShadow: '0 2px 12px rgba(0,0,0,0.3)', font: '13px sans-serif', minWidth: '150px',
});
document.body.appendChild(menu);
const hide = () => { menu.style.display = 'none'; };
const addItem = (text, kind, idx) => {
  const it = document.createElement('div');
  it.textContent = text;
  Object.assign(it.style, {padding: '8px 16px', cursor: 'pointer'});
  it.addEventListener('mouseenter', () => { it.style.background = '#eaf2ff'; });
  it.addEventListener('mouseleave', () => { it.style.background = 'white'; });
  it.addEventListener('click', () => { hide(); req.data = {kind: [kind], idx: [idx], n: [Date.now()]}; });
  menu.appendChild(it);
};
view.el.addEventListener('contextmenu', (e) => {
  const bi = bsrc.inspected.indices, ni = nsrc.inspected.indices;
  const gci = objmenu ? gcs.inspected.indices : [], gri = objmenu ? grs.inspected.indices : [];
  const rsi = objmenu ? rsrc.inspected.indices : [];
  // On a node dot only node options are offered, never the channels meeting there; a channel gate offers its channel.
  const ci = (!chanmenu || bi.length || ni.length || gri.length || rsi.length) ? []
    : (gci.length ? [gcs.data.ci[gci[0]]] : src.inspected.indices);
  // BC nodes offered: the one under the cursor plus any at either end of the hovered channel.
  const bcs = new Map();
  if (bi.length) bcs.set(bsrc.data.node[bi[0]], bi[0]);
  if (ci.length) {
    for (const n of [src.data.UPNODE[ci[0]], src.data.DOWNNODE[ci[0]]]) {
      const k = Array.from(bsrc.data.node).indexOf(n);
      if (k >= 0 && !bcs.has(n)) bcs.set(n, k);
    }
  }
  // Source flow is offered only for the node dot directly under the cursor.
  const under = bi.length ? bsrc.data.node[bi[0]]
    : (ni.length ? nsrc.data.node[ni[0]] : (grs.inspected.indices.length ? grs.data.node[grs.inspected.indices[0]] : null));
  const sfNode = (under != null && srcnodes.includes(under)) ? under : null;
  const wqNode = (under != null && wqnodes.includes(under)) ? under : null;
  const wqbNode = (under != null && wqbnodes.includes(under)) ? under : null;
  if (!ci.length && !bcs.size && sfNode == null && wqNode == null && wqbNode == null && !gci.length && !gri.length && !rsi.length) { hide(); return; }
  e.preventDefault();
  menu.replaceChildren();
  if (ci.length) addItem('View channel info', 'chan', ci[0]);
  if (rsi.length) addItem('View reservoir', 'res', rsi[0]);
  if (rsi.length && rsrc.data.src[rsi[0]]) addItem('View source flow data', 'ressrc', rsi[0]);
  if (gci.length) addItem('View hydraulic structure', 'gatec', gci[0]);
  if (gri.length) addItem('View hydraulic structure', 'gater', gri[0]);
  for (const [n, k] of bcs) addItem(bcs.size > 1 ? `View BC data (node ${n})` : 'View BC data', 'bc', k);
  if (sfNode != null) addItem('View source flow data', 'src', sfNode);
  // A node with both a boundary and another input offers each separately.
  const both = wqNode != null && wqbNode != null;
  if (wqbNode != null) addItem(both ? 'View water quality data (boundary)' : 'View water quality data', 'wqb', wqbNode);
  if (wqNode != null) addItem(both ? 'View water quality data (other)' : 'View water quality data', 'wq', wqNode);
  menu.style.left = e.clientX + 'px';
  menu.style.top = e.clientY + 'px';
  menu.style.display = 'block';
});
document.addEventListener('mousedown', (e) => { if (!menu.contains(e.target)) hide(); });
document.addEventListener('keydown', (e) => { if (e.key === 'Escape') hide(); });
window.addEventListener('wheel', hide, {passive: true});

// Channel tooltip drawn here (not by HoverTool) so it can be skipped when a BC node is under the cursor.
const tip = document.createElement('div');
Object.assign(tip.style, {
  position: 'fixed', display: 'none', zIndex: 9999, pointerEvents: 'none', background: 'white',
  padding: '6px 10px', border: '1px solid #ccc', borderRadius: '4px', font: '12px sans-serif',
  boxShadow: '0 1px 6px rgba(0,0,0,0.2)',
});
document.body.appendChild(tip);
const otip = tip.cloneNode(false);
otip.style.display = 'none';
document.body.appendChild(otip);
const ntip = tip.cloneNode(false);
ntip.style.display = 'none';
document.body.appendChild(ntip);
const ctip = tip.cloneNode(false);
ctip.style.display = 'none';
document.body.appendChild(ctip);
const esc = (s) => String(s).replace(/[&<>]/g, (c) => ({'&': '&amp;', '<': '&lt;', '>': '&gt;'}[c]));
let lit = -1;
const setHover = (i) => {
  if (i === lit) return;
  lit = i;
  hsrc.data = i < 0 ? {xs: [], ys: []} : {xs: [src.data.xs[i]], ys: [src.data.ys[i]]};
};
view.el.addEventListener('mousemove', (e) => {
  // Output-location tooltip yields to the node, BC node and hydraulic-structure tooltips.
  const oi = osrc.inspected.indices;
  const blocked = bsrc.inspected.indices.length > 0 || nsrc.inspected.indices.length > 0
                  || gcs.inspected.indices.length > 0 || grs.inspected.indices.length > 0
                  || rsrc.inspected.indices.length > 0 || cnsrc.inspected.indices.length > 0;
  // Node and BC-node tooltips yield to hydraulic structures and reservoirs (whose tooltips are drawn by Bokeh).
  const bi0 = bsrc.inspected.indices, ni0 = nsrc.inspected.indices;
  const overGate = gcs.inspected.indices.length > 0 || grs.inspected.indices.length > 0
                   || rsrc.inspected.indices.length > 0;
  if (!overGate && (bi0.length || ni0.length)) {
    ntip.innerHTML = bi0.length
      ? `<b>Boundary node:</b> ${bsrc.data.node[bi0[0]]}<br><b>Inputs:</b> ${esc(bsrc.data.label[bi0[0]])}${bsrc.data.info[bi0[0]]}`
      : `<b>Node:</b> ${nsrc.data.node[ni0[0]]}${nsrc.data.info[ni0[0]]}`;
    ntip.style.left = (e.clientX + 14) + 'px';
    ntip.style.top = (e.clientY + 14) + 'px';
    ntip.style.display = 'block';
  } else {
    ntip.style.display = 'none';
  }
  // Reservoir-connection tooltip yields to nodes, hydraulic structures and reservoirs.
  const cni = cnsrc.inspected.indices;
  if (cni.length && !overGate && !bi0.length && !ni0.length) {
    ctip.innerHTML = cnsrc.data.info[cni[0]];
    ctip.style.left = (e.clientX + 14) + 'px';
    ctip.style.top = (e.clientY + 14) + 'px';
    ctip.style.display = 'block';
  } else {
    ctip.style.display = 'none';
  }
  if (oi.length && !blocked) {
    otip.replaceChildren();
    const b = document.createElement('b');
    b.textContent = osrc.data.label[oi[0]];
    otip.appendChild(b);
    otip.style.left = (e.clientX + 14) + 'px';
    otip.style.top = (e.clientY + 14) + 'px';
    otip.style.display = 'block';
  } else {
    otip.style.display = 'none';
  }
  const ci = src.inspected.indices;
  const overNode = bsrc.inspected.indices.length > 0 || nsrc.inspected.indices.length > 0
                   || osrc.inspected.indices.length > 0 || gcs.inspected.indices.length > 0
                   || grs.inspected.indices.length > 0 || rsrc.inspected.indices.length > 0
                   || cnsrc.inspected.indices.length > 0;
  if (!ci.length || overNode) { tip.style.display = 'none'; setHover(-1); return; }
  const i = ci[0];
  setHover(i);
  tip.innerHTML = `<b>Channel:</b> ${src.data.CHAN_NO[i]}<br><b>Up \u2192 Down:</b> ${src.data.UPNODE[i]} \u2192 ${src.data.DOWNNODE[i]}`;
  tip.style.left = (e.clientX + 14) + 'px';
  tip.style.top = (e.clientY + 14) + 'px';
  tip.style.display = 'block';
});
view.el.addEventListener('mouseleave', () => {
  tip.style.display = 'none'; otip.style.display = 'none'; ntip.style.display = 'none'; ctip.style.display = 'none';
  setHover(-1);
});
"""

# Drag a pop-up by its title (.xs-drag); the popup host carries .xs-popup. Installed once per page.
_DRAG_JS = """
if (window.__dsm2drag) return;
window.__dsm2drag = true;
let drag = null;
document.addEventListener('pointerdown', (e) => {
  const path = e.composedPath();
  if (!path.some((n) => n.classList && n.classList.contains('xs-drag'))) return;
  const host = path.find((n) => n.classList && n.classList.contains('xs-popup'));
  if (!host) return;
  const area = host.getRootNode().host || host.parentElement;
  const r = host.getBoundingClientRect();
  drag = {host, area, dx: e.clientX - r.left, dy: e.clientY - r.top};
  e.preventDefault();
});
document.addEventListener('pointermove', (e) => {
  if (!drag) return;
  const pr = drag.area.getBoundingClientRect();
  const left = Math.min(Math.max(e.clientX - pr.left - drag.dx, 0), pr.width - 120);
  const top = Math.min(Math.max(e.clientY - pr.top - drag.dy, 0), pr.height - 48);
  Object.assign(drag.host.style, {left: left + 'px', top: top + 'px', right: 'auto'});
});
document.addEventListener('pointerup', () => { drag = null; });
"""

# (column, label, format, unit)
_INFO_FIELDS = [
    ("CHAN_NO", "Channel No", "{:d}", ""),
    ("LENGTH", "Length", "{:,.0f}", " ft"),
    ("MANNING", "Manning n", "{:.4f}", ""),
    ("DISPERSION", "Dispersion", "{:,.2f}", " ft²/s"),
    ("UPNODE", "Upnode", "{:d}", ""),
    ("DOWNNODE", "Downnode", "{:d}", ""),
    ("DX", "DX", "{:,.2f}", " ft"),
]

_LOGO_SVG = (
    "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32' fill='none' stroke='#1a73e8' "
    "stroke-width='2'><circle cx='6' cy='7' r='3'/><circle cx='26' cy='7' r='3'/>"
    "<circle cx='16' cy='16' r='3'/><circle cx='7' cy='26' r='3'/><circle cx='25' cy='26' r='3'/>"
    "<path d='M8.5 9l5.5 5M23.5 9l-5.5 5M14 18l-5 6M18 18l5 6'/></svg>"
)
_MAP_ICON = (
    "<svg width='20' height='20' viewBox='0 0 24 24' fill='none' stroke='currentColor' stroke-width='2' "
    "stroke-linejoin='round'><path d='M3 6l6-2 6 2 6-2v14l-6 2-6-2-6 2z'/><path d='M9 4v14M15 6v14'/></svg>"
)

_ARROW_SVG = (
    "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 100 56'><polygon "
    "points='8,20 54,20 54,7 92,28 54,49 54,36 8,36' fill='none' stroke='#7a5c00' "
    "stroke-width='8' stroke-linejoin='round'/></svg>"
)
_ARROW_URL = "data:image/svg+xml;base64," + base64.b64encode(_ARROW_SVG.encode()).decode()
_ARROW_SIZE = (20, 11)  # screen px

_MOUSE_COORD_JS = """
const R = 6378137;
const lon = cb_obj.x / R * 180 / Math.PI;
const lat = (2 * Math.atan(Math.exp(cb_obj.y / R)) - Math.PI / 2) * 180 / Math.PI;
div.text = `Lat: ${Math.abs(lat).toFixed(5)}° ${lat >= 0 ? 'N' : 'S'} &nbsp;|&nbsp; ` +
           `Lon: ${Math.abs(lon).toFixed(5)}° ${lon >= 0 ? 'E' : 'W'} &nbsp;|&nbsp; NAD 83`;
"""

# Reservoir icons scale with zoom (14 px tall at the home view, 10-56 px overall).
_RES_SIZE_JS = """
let w, h;
try { w = p.inner_width; h = p.inner_height; } catch (e) { return; }
const x = p.x_range;
if (!w || !h || x.start == null || x.end == null) return;
const home = Math.max(home_w, home_h * w / h);
const s = Math.min(56, Math.max(10, 14 * Math.pow(home / (x.end - x.start), 0.3)));
rend.glyph.size = s;
hit.glyph.size = s * 1.05;
ring.glyph.size = s * 1.8;
const mpp = (x.end - x.start) / w;
for (const [srcs] of [[dots], [dicu_dots]]) {
  const d = srcs.data;
  srcs.data = {
    x0: d.x0, y0: d.y0,
    x: Array.from(d.x0, (v) => v + 0.5 * s * mpp), y: Array.from(d.y0, (v) => v - 0.38 * s * mpp),
  };
}
"""

# Moves the selection highlight onto the selected gate icon (k: 0 = channel gate, 1 = reservoir gate).
_GATE_SEL_JS = """
const gd = gsel.data;
if (gd.i.length) {
  const gs = gd.k[0] === 0 ? sc : sr;
  const gx = gs.data.x[gd.i[0]], gy = gs.data.y[gd.i[0]];
  if (gd.x[0] !== gx || gd.y[0] !== gy) gsel.data = {i: gd.i, k: gd.k, x: [gx], y: [gy]};
}
"""

# Gates scale with zoom (16 px wide at the home view, 12-40 px overall). Channel gates sit a fixed
# screen distance from their node, along the channel, so they stay beside the node at any zoom.
_GATE_SIZE_JS = """
let w, h;
try { w = p.inner_width; h = p.inner_height; } catch (e) { return; }
const x = p.x_range;
if (!w || !h || x.start == null || x.end == null) return;
const home = Math.max(home_w, home_h * w / h);
const s = Math.min(40, Math.max(12, 16 * Math.pow(home / (x.end - x.start), 0.18)));
for (const r of [rc, rr]) {
  r.glyph.w = {value: s, units: 'screen'};
  r.glyph.h = {value: s * 0.62, units: 'screen'};
}
hc.glyph.size = s * 0.8;
hr.glyph.size = s * 0.8;
const off = (s * 0.5 + 8) * (x.end - x.start) / w;
const d = sc.data;
sc.data = Object.assign({}, d, {
  x: Array.from(d.nx, (v, i) => v + d.dx[i] * off),
  y: Array.from(d.ny, (v, i) => v + d.dy[i] * off),
});
for (const [r, pad] of [[gouter, 20], [ginner, 12], [gline, 5]]) {
  r.glyph.width = {value: s + pad, units: 'screen'};
  r.glyph.height = {value: s * 0.62 + pad, units: 'screen'};
}
""" + _GATE_SEL_JS

# Pins scale with zoom (9 px tall at the home view, 6-30 px overall). The hover target
# is shifted up to the pin head, since the pin's tip sits on the location.
_OUTPUT_SIZE_JS = """
let w, h;
try { w = p.inner_width; h = p.inner_height; } catch (e) { return; }
const x = p.x_range;
if (!w || !h || x.start == null || x.end == null) return;
const home = Math.max(home_w, home_h * w / h);
const ph = Math.min(30, Math.max(6, 9 * Math.pow(home / (x.end - x.start), 0.45)));
rend.glyph.h = {value: ph, units: 'screen'};
rend.glyph.w = {value: ph * 0.69, units: 'screen'};
const mpp = (x.end - x.start) / w;
const d = hit_src.data;
hit_src.data = {x: d.x, y0: d.y0, y: Array.from(d.y0, (v) => v + ph * 0.6 * mpp), label: d.label};
hit.glyph.size = ph * 0.75;
"""

_ZOOM_JS = """
for (const r of [p.x_range, p.y_range]) {
  const c = (r.start + r.end) / 2, h = (r.end - r.start) / 2 * factor;
  r.start = c - h; r.end = c + h;
}
"""

# Header tabs: show one view, hide the other, and mark the active tab button.
_TAB_JS = """
map_row.visible = show_map;
compare_row.visible = !show_map;
map_btn.css_classes = show_map ? ['tab-active'] : [];
compare_btn.css_classes = show_map ? [] : ['tab-active'];
"""

_FIT_LEFT_JS = """
let w, h;
try { w = p.inner_width; h = p.inner_height; } catch (e) { return; }
if (!cb_obj.text || !w || !h) return;
const [x0, x1, y0, y1, , res] = JSON.parse(cb_obj.text);
const avail = Math.max(w - (res == null ? reserve : res), 240);  // map pixels left of any open pop-up
const mpp = Math.max((x1 - x0) / avail, (y1 - y0) / h);
const cx = (x0 + x1) / 2, cy = (y0 + y1) / 2;
p.x_range.start = cx - mpp * avail / 2; p.x_range.end = p.x_range.start + mpp * w;
p.y_range.start = cy - mpp * h / 2; p.y_range.end = cy + mpp * h / 2;
"""

_ZOOM_SELECTED_JS = """
const idx = src.selected.indices;
if (!idx.length) { p.reset.emit(); return; }
const xs = src.data.xs[idx[0]], ys = src.data.ys[idx[0]];
const x0 = Math.min(...xs), x1 = Math.max(...xs), y0 = Math.min(...ys), y1 = Math.max(...ys);
const pad = Math.max(x1 - x0, y1 - y0, 1000) * 1.5;
p.x_range.start = x0 - pad; p.x_range.end = x1 + pad;
p.y_range.start = y0 - pad; p.y_range.end = y1 + pad;
"""


@functools.lru_cache(maxsize=4)
def _load_output_locations(echo_file):
    """Return [(names, chan_no, distance_ft or None for 'length')] from OUTPUT_CHANNEL, one per location."""
    table = _load_echo(echo_file).get("OUTPUT_CHANNEL")
    if table is None:
        return []
    locs = {}
    for rec in table.to_dict("records"):
        dist = str(rec["DISTANCE"]).strip()
        key = (int(rec["CHAN_NO"]), None if dist.lower() == "length" else float(dist))
        names = locs.setdefault(key, [])
        if str(rec["NAME"]) not in names:
            names.append(str(rec["NAME"]))
    return [(", ".join(names), chan, dist) for (chan, dist), names in locs.items()]


@functools.lru_cache(maxsize=4)
def _load_gates(echo_file):
    """Return [(name, from_obj, from_identifier, to_node)] from the GATE table."""
    table = _load_echo(echo_file).get("GATE")
    if table is None:
        return []
    return [
        (str(r["NAME"]), str(r["FROM_OBJ"]).lower(), str(r["FROM_IDENTIFIER"]), int(r["TO_NODE"]))
        for r in table.to_dict("records")
    ]


@functools.lru_cache(maxsize=4)
def _load_gate_devices(echo_file):
    """Return {gate name: (weir device rows, pipe device rows)} from GATE_WEIR_DEVICE / GATE_PIPE_DEVICE."""
    echo = _load_echo(echo_file)
    devices = {}
    for k, table_name in enumerate(("GATE_WEIR_DEVICE", "GATE_PIPE_DEVICE")):
        table = echo.get(table_name)
        if table is None:
            continue
        for rec in table.to_dict("records"):
            devices.setdefault(str(rec["GATE_NAME"]), ([], []))[k].append(rec)
    return devices


@functools.lru_cache(maxsize=4)
def _load_oprules(echo_file):
    """Return (parsed operating rules, {lower-case series name: OPRULE_TIME_SERIES row})."""
    echo = _load_echo(echo_file)

    def records(name):
        table = echo.get(name)
        return [] if table is None else table.to_dict("records")

    expressions = {str(r["NAME"]): str(r["DEFINITION"]) for r in records("OPRULE_EXPRESSION")}
    series = {
        str(r["NAME"]).lower(): {
            "name": str(r["NAME"]), "fillin": str(r["FILLIN"]), "file": str(r["FILE"]), "path": str(r["PATH"]),
        }
        for r in records("OPRULE_TIME_SERIES")
    }
    return parse_rules(records("OPERATING_RULE"), expressions), series


def _add_dx(tables, echo_file):
    """Give CHANNEL a DX column when the echo file has none.

    Older echo files set DX with the SCALAR ``deltax``: a number is the DX of every channel, and a file name is a CSV
    without header (channel number, DX) in the study directory. DX stays NaN where it cannot be found.
    """
    channel = tables.get("CHANNEL")
    if channel is None or "DX" in channel.columns:
        return
    scalar = tables.get("SCALAR")
    hits = [] if scalar is None else [
        str(value).strip() for name, value in zip(scalar["NAME"], scalar["VALUE"]) if str(name).lower() == "deltax"
    ]
    dx = pd.Series(float("nan"), index=channel.index)
    if hits:
        try:
            dx = pd.Series(float(hits[0]), index=channel.index)
        except ValueError:
            envvar = tables.get("ENVVAR")
            env = dict(zip(envvar["NAME"], envvar["VALUE"])) if envvar is not None else {}
            try:
                path = _resolve_file(echo_file, hits[0], env, "file")
                table = pd.read_csv(path, header=None, usecols=[0, 1]).apply(pd.to_numeric, errors="coerce").dropna()
                dx = channel["CHAN_NO"].astype(int).map(dict(zip(table[0].astype(int), table[1]))).astype(float)
            except (OSError, ValueError, pd.errors.ParserError) as exc:  # FileNotFoundError is an OSError
                logging.getLogger(__name__).warning("DX not read from deltax = %s: %s", hits[0], exc)
    tables["CHANNEL"] = channel.assign(DX=dx)


# Echo-file tables a qual / GTM echo file lacks, and the tidefile table (under hydro/input) each is read from.
_TIDEFILE_TABLES = {
    "CHANNEL": "channel", "GATE": "gate", "RESERVOIR": "reservoir", "RESERVOIR_CONNECTION": "reservoir_connection",
}


def _tidefile_path(tables, echo_file):
    """Path of the hydro tidefile named in the TIDEFILE table of a qual / GTM echo file, or None."""
    tidefile = tables.get("TIDEFILE")
    if tidefile is None or tidefile.empty:
        return None
    envvar = tables.get("ENVVAR")
    env = dict(zip(envvar["NAME"], envvar["VALUE"])) if envvar is not None else {}
    return _resolve_file(echo_file, str(tidefile["FILE"].iloc[0]), env, "Tidefile")


def _tidefile_table(h5, name):
    """A table of ``hydro/input`` as a DataFrame with upper-case column names and text instead of bytes."""
    data = h5["hydro/input/" + name][()]
    cols = {}
    for col in data.dtype.names:
        values = data[col]
        cols[col.upper()] = [v.decode().strip() for v in values] if values.dtype.kind == "S" else values
    return pd.DataFrame(cols)


def _add_tidefile_channels(tables, echo_file):
    """Give a water quality echo file the CHANNEL, GATE, RESERVOIR and RESERVOIR_CONNECTION tables it lacks.

    Qual and GTM echo files do not list them; they are in ``hydro/input`` of the hydro tidefile the run reads.
    """
    if "CHANNEL" in tables:
        return
    path = _tidefile_path(tables, echo_file)
    if path is None:
        return
    import h5py

    with h5py.File(path, "r") as h5:
        for table, name in _TIDEFILE_TABLES.items():
            if table not in tables and "hydro/input/" + name in h5:
                tables[table] = _tidefile_table(h5, name)


@functools.lru_cache(maxsize=4)
def _load_wq_boundary_nodes(echo_file):
    """Return {node: lower-case boundary names} of the water quality boundary nodes.

    These are the hydro boundary flow nodes with sign 1 and the boundary stage nodes (stage rows have no sign),
    read from the tidefile.
    """
    import h5py

    path = _tidefile_path(_load_echo(echo_file), echo_file)
    if path is None:
        return {}
    nodes = {}
    with h5py.File(path, "r") as h5:
        if "hydro/input/boundary_flow" in h5:
            for rec in h5["hydro/input/boundary_flow"][()]:
                if int(rec["sign"]) == 1:
                    nodes.setdefault(int(rec["node"]), set()).add(rec["name"].decode().strip().lower())
        if "hydro/input/boundary_stage" in h5:
            for rec in h5["hydro/input/boundary_stage"][()]:
                nodes.setdefault(int(rec["node"]), set()).add(rec["name"].decode().strip().lower())
    return {n: frozenset(v) for n, v in nodes.items()}


def _split_wq_rows(rows, bc_names):
    """Split the NODE_CONCENTRATION rows of one node into (boundary rows, other rows).

    A row is the boundary input when it has the name of the hydro boundary at the node; at a boundary node
    where no name matches, all rows count as boundary inputs.
    """
    if bc_names is None:
        return [], rows
    bc = [r for r in rows if r["name"].lower() in bc_names] or rows
    return bc, [r for r in rows if r not in bc]


@functools.lru_cache(maxsize=4)
def _load_echo(echo_file):
    tables = load_echo_file(echo_file)
    _add_tidefile_channels(tables, echo_file)
    _add_dx(tables, echo_file)
    return tables


@functools.lru_cache(maxsize=4)
def _load_node_concentrations(echo_file):
    """Return {node: [NODE_CONCENTRATION row dicts]}; VARIABLE is the water quality constituent (ec, ...)."""
    table = _load_echo(echo_file).get("NODE_CONCENTRATION")
    rows = {}
    for rec in ([] if table is None else table.to_dict("records")):
        node = int(rec["NODE_NO"])
        rows.setdefault(node, []).append({
            "name": str(rec["NAME"]), "node": node, "kind": str(rec["VARIABLE"]).lower(), "type": str(rec["VARIABLE"]).upper(),
            "fillin": str(rec["FILLIN"]), "file": str(rec["FILE"]), "path": str(rec["PATH"]),
        })
    return rows


@functools.lru_cache(maxsize=4)
def _load_xsections(echo_file):
    """Return {chan_no: XSECT_LAYER rows} (DIST is the fraction of channel length from the upnode)."""
    table = _load_echo(echo_file).get("XSECT_LAYER")
    if table is None:
        return {}
    table = table.copy()
    for col in ("DIST", "ELEV", "AREA", "WIDTH", "WET_PERIM"):
        table[col] = table[col].astype(float)
    table["CHAN_NO"] = table["CHAN_NO"].astype(int)
    return {n: g.reset_index(drop=True) for n, g in table.groupby("CHAN_NO")}


@functools.lru_cache(maxsize=4)
def _load_boundary_rows(echo_file):
    """Return {node: [BC row dicts]} from BOUNDARY_FLOW / BOUNDARY_STAGE."""
    rows = {}
    for table_name, kind in (("BOUNDARY_FLOW", "flow"), ("BOUNDARY_STAGE", "stage")):
        table = _load_echo(echo_file).get(table_name)
        if table is None:
            continue
        for rec in table.to_dict("records"):
            node = int(rec["NODE"])
            rows.setdefault(node, []).append({
                "name": str(rec["NAME"]), "kind": kind, "node": node,
                "sign": int(rec["SIGN"]) if rec.get("SIGN") is not None else None,
                "fillin": str(rec["FILLIN"]), "file": str(rec["FILE"]), "path": str(rec["PATH"]),
            })
    return rows


@functools.lru_cache(maxsize=4)
def _reservoir_nodes(echo_file):
    """Return {lower-case reservoir name: sorted nodes it touches} from RESERVOIR_CONNECTION and reservoir gates."""
    nodes = {}
    conn = _load_echo(echo_file).get("RESERVOIR_CONNECTION")
    for rec in ([] if conn is None else conn.to_dict("records")):
        nodes.setdefault(str(rec["RES_NAME"]).lower(), set()).add(int(rec["NODE"]))
    for _, obj, ident, node in _load_gates(echo_file):
        if obj == "reservoir":
            nodes.setdefault(ident.lower(), set()).add(node)
    return {k: sorted(v) for k, v in nodes.items()}


@functools.lru_cache(maxsize=4)
def _load_source_rows(echo_file):
    """Return {node: [source-flow row dicts]} from SOURCE_FLOW; DICU sources are those named ``dicu_*``."""
    return _source_rows(echo_file, "SOURCE_FLOW", "NODE")


@functools.lru_cache(maxsize=4)
def _load_reservoir_source_rows(echo_file):
    """Return {lower-case reservoir name: [source-flow row dicts]} from SOURCE_FLOW_RESERVOIR."""
    return _source_rows(echo_file, "SOURCE_FLOW_RESERVOIR", "RES_NAME")


def _source_rows(echo_file, table_name, key_col):
    table = _load_echo(echo_file).get(table_name)
    rows = {}
    for rec in ([] if table is None else table.to_dict("records")):
        name = str(rec["NAME"])
        group = "DICU" if name.lower().startswith("dicu") else "Other"
        key = int(rec[key_col]) if key_col == "NODE" else str(rec[key_col]).lower()
        extra = [("Group", group)] + ([("Reservoir", str(rec[key_col]))] if key_col != "NODE" else [])
        rows.setdefault(key, []).append({
            "name": name, "kind": "flow", "node": key if key_col == "NODE" else None, "sign": int(rec["SIGN"]),
            "fillin": str(rec["FILLIN"]), "file": str(rec["FILE"]), "path": str(rec["PATH"]),
            "group": group, "label": f"{name} ({group})", "extra": extra,
        })
    return rows


@functools.lru_cache(maxsize=2)
def _load_reservoir_geo(res_geo, conn_geo):
    """Return (reservoir points, connection lines) in web-mercator."""
    return gpd.read_file(res_geo).to_crs(epsg=3857), gpd.read_file(conn_geo).to_crs(epsg=3857)


def _build_reservoirs(echo_file, nodes):
    """Return (reservoir columns, connection columns) for the map, cross-referenced with the echo file.

    Reservoirs and connections the echo file does not define are left out. The connection lines join a
    reservoir point to a channel node; that node is found from the id suffix or from the nearest node
    the reservoir touches.
    """
    pts, conns = _load_reservoir_geo(_DEFAULT_RES_GEO, _DEFAULT_RESCONN_GEO)
    echo = _load_echo(echo_file)

    def records(name):
        table = echo.get(name)
        return [] if table is None else table.to_dict("records")

    info = {str(r["NAME"]).lower(): r for r in records("RESERVOIR")}
    coefs = {
        (str(r["RES_NAME"]).lower(), int(r["NODE"])): (float(r["COEF_IN"]), float(r["COEF_OUT"]))
        for r in records("RESERVOIR_CONNECTION")
    }
    res_nodes = _reservoir_nodes(echo_file)
    node_xy = {int(n): (g.x, g.y) for n, g in zip(nodes["id"], nodes.geometry)}

    res = {"x": [], "y": [], "name": [], "info": []}
    located = []
    for rec in pts.to_dict("records"):
        full = str(rec["full_name"])
        name = _RESERVOIR_IDS.get(rec["id"]) or re.sub(r"\W+", "_", full.lower()).strip("_")
        pt = rec["geometry"]
        located.append((name, full, pt.x, pt.y))
        if info and name not in info:
            continue
        lines = [f"<b>Reservoir:</b> {html.escape(name)}"]
        lines.append("Connected nodes: " + (", ".join(map(str, res_nodes.get(name, []))) or "none"))
        res["x"].append(pt.x)
        res["y"].append(pt.y)
        res["name"].append(name)
        res["info"].append("<br>".join(lines))

    conn = {"xs": [], "ys": [], "info": [], "name": [], "node": []}
    for rec in conns.to_dict("records"):
        coords = _line_coords(rec["geometry"])
        ends = (coords[0], coords[-1])
        # The end nearest a reservoir point is the reservoir end; the other end is at a channel node.
        _, k, i = min(
            (math.hypot(e[0] - x, e[1] - y), k, i) for i, (_, _, x, y) in enumerate(located) for k, e in enumerate(ends)
        )
        name, full = located[i][0], located[i][1]
        if info and name not in info:
            continue
        far, known = ends[1 - k], res_nodes.get(name)
        # An id suffix names the node only if the line really ends there (decker_1 / decker_2 are not nodes).
        m = re.search(r"_(\d+)$", str(rec["id"]))
        node = int(m.group(1)) if m and int(m.group(1)) in node_xy else None
        if node is not None and math.dist(far, node_xy[node]) < 300:
            if known and node not in known:
                continue
        else:
            pool = [n for n in (known or node_xy) if n in node_xy]
            node = min(pool, key=lambda n: math.hypot(node_xy[n][0] - far[0], node_xy[n][1] - far[1]), default=None)
        lines = ["<b>Reservoir connection</b>", f"{html.escape(full)} \u2194 node {node}"]
        if (name, node) in coefs:
            lines.append("Coefficient in / out: {:g} / {:g}".format(*coefs[(name, node)]))
        elif known and node in known:
            lines.append("Connected through a gate")
        conn["xs"].append([c[0] for c in coords])
        conn["ys"].append([c[1] for c in coords])
        conn["info"].append("<br>".join(lines))
        conn["node"].append(node)
        conn["name"].append(name)
    return res, conn


@functools.lru_cache(maxsize=4)
def _load_reservoir_props(echo_file):
    """Return {lower-case reservoir name: properties} from RESERVOIR, RESERVOIR_VOL, RESERVOIR_IC, RESERVOIR_CONNECTION, GATE.

    ``area`` is in million sq ft, ``curve`` is [(elevation ft, area acres)] sorted by elevation.
    """
    echo = _load_echo(echo_file)

    def records(name):
        table = echo.get(name)
        return [] if table is None else table.to_dict("records")

    props = {}
    for r in records("RESERVOIR"):
        props[str(r["NAME"]).lower()] = {
            "name": str(r["NAME"]), "area": float(r["AREA"]), "bot_elev": float(r["BOT_ELEV"]),
            "ic_stage": None, "curve": [], "connections": [], "gates": [],
        }
    for r in records("RESERVOIR_VOL"):
        if str(r["RES_NAME"]).lower() in props:
            props[str(r["RES_NAME"]).lower()]["curve"].append((float(r["ELEV"]), float(r["AREA"])))
    for r in records("RESERVOIR_IC"):
        if str(r["RES_NAME"]).lower() in props:
            props[str(r["RES_NAME"]).lower()]["ic_stage"] = float(r["STAGE"])
    for r in records("RESERVOIR_CONNECTION"):
        if str(r["RES_NAME"]).lower() in props:
            props[str(r["RES_NAME"]).lower()]["connections"].append(
                (int(r["NODE"]), float(r["COEF_IN"]), float(r["COEF_OUT"]))
            )
    for name, obj, ident, node in _load_gates(echo_file):
        if obj == "reservoir" and ident.lower() in props:
            props[ident.lower()]["gates"].append((name, node))
    return props


def _echo_env(echo_file):
    envvar = _load_echo(echo_file).get("ENVVAR")
    return dict(zip(envvar["NAME"], envvar["VALUE"])) if envvar is not None else {}


def _resolve_file(echo_file, name, env, what):
    """Locate a file named in an echo file; relative names are relative to the study dir (parent of the echo's folder)."""
    name = re.sub(
        r"\$\{(\w+)\}", lambda m: str(env.get(m.group(1), os.environ.get(m.group(1), m.group(0)))), name
    )
    echo_dir = pathlib.Path(echo_file).resolve().parent
    for base in (echo_dir.parent, echo_dir, pathlib.Path.cwd()):
        cand = (base / name).resolve()
        if cand.is_file():
            return str(cand)
    raise FileNotFoundError(f"{what} not found: {name}")


def _resolve_dss(echo_file, name):
    """Locate a BC DSS file; relative names are relative to the study dir (parent of the echo's folder)."""
    return _resolve_file(echo_file, name, _echo_env(echo_file), "DSS file")


def _run_window(echo_file):
    """Model run period (start, end) as Timestamps from ENVVAR, or None."""
    env = _echo_env(echo_file)
    if not (env.get("START_DATE") and env.get("END_DATE")):
        return None

    def stamp(date, hhmm):
        return pd.to_datetime(date, format="%d%b%Y") + pd.Timedelta(hours=int(hhmm[:2]), minutes=int(hhmm[2:]))

    return stamp(env["START_DATE"], env.get("START_TIME", "0000")), stamp(env["END_DATE"], env.get("END_TIME", "0000"))


@functools.lru_cache(maxsize=8)
def _dss_catalog(dss_path):
    import pyhecdss

    logging.getLogger("pyhecdss").setLevel(logging.WARNING)  # pyhecdss mis-formats some debug messages
    with pyhecdss.DSSFile(dss_path) as dss:
        return dss.read_catalog()


@functools.lru_cache(maxsize=32)
def _read_bc_series(echo_file, dss_name, path, constant_units="cfs"):
    """Return (full-record DataFrame, units, model run period or None) for a BC / source-flow DSS path."""
    import pyhecdss

    if dss_name.strip().lower() == "constant":
        window = _run_window(echo_file)
        if window is None:
            raise ValueError("constant input, but the echo file has no run period")
        df = pd.DataFrame({"constant": [float(path)] * 2}, index=pd.DatetimeIndex(list(window)))
        return df, constant_units, window

    # The path's D part is usually blank, so look the record(s) up in the catalog instead.
    # DSS stores path parts in upper case, but echo files may not.
    a, b, c, _, e, f = path.upper().split("/")[1:7]
    dss_path = _resolve_dss(echo_file, dss_name)
    cat = _dss_catalog(dss_path)
    hits = cat[(cat.A == a) & (cat.B == b) & (cat.C == c) & (cat.E == e) & (cat.F == f)]
    if hits.empty:
        raise KeyError(f"path not found in DSS file: {path}")
    with pyhecdss.DSSFile(dss_path) as dss:
        parts = []
        for pathname in dss.get_pathnames(hits):
            # Gate schedules are irregular (E part IR-*), which read_rts cannot read.
            reader = dss.read_its if pathname.split("/")[5].upper().startswith("IR-") else dss.read_rts
            df, units, _ = reader(pathname)
            parts.append(df)
    df = pd.concat(parts) if len(parts) > 1 else parts[0]
    if isinstance(df.index, pd.PeriodIndex):
        df.index = df.index.to_timestamp()
    df = df[~df.index.duplicated()].sort_index()
    return df, units, _run_window(echo_file)


@functools.lru_cache(maxsize=4)
def _load_network(echo_file, channel_geo, node_geo):
    """Return (channels, nodes) GeoDataFrames in web-mercator, channels joined to the CHANNEL table."""
    chan_table = _load_echo(echo_file)["CHANNEL"].copy()
    for col, _, _, _ in _INFO_FIELDS:
        chan_table[col] = chan_table[col].astype(float)
    for col in ("CHAN_NO", "UPNODE", "DOWNNODE"):
        chan_table[col] = chan_table[col].astype(int)

    # Plain read: the pydsm loader buffers geometry into polygons, we need lines.
    chans = gpd.read_file(channel_geo).to_crs(epsg=3857)
    chans = chans.merge(chan_table, left_on="id", right_on="CHAN_NO")

    nodes = gpd.read_file(node_geo).to_crs(epsg=3857)
    used = set(chans["UPNODE"]) | set(chans["DOWNNODE"])
    nodes = nodes[nodes["id"].isin(used)].reset_index(drop=True)
    return chans, nodes


def _orient_lines(lines, chans, nodes):
    """Reverse any centerline whose vertex order runs DOWNNODE -> UPNODE."""
    pos = dict(zip(nodes["id"], zip(nodes.geometry.x, nodes.geometry.y)))
    out = []
    for coords, up, down in zip(lines, chans["UPNODE"], chans["DOWNNODE"]):
        if up in pos and down in pos:
            sx, sy = coords[0]
            d_up = math.hypot(sx - pos[up][0], sy - pos[up][1])
            d_down = math.hypot(sx - pos[down][0], sy - pos[down][1])
            if d_down < d_up:
                coords = coords[::-1]
        out.append(coords)
    return out


def _arrow_data(lines):
    """Midpoint and heading (radians, math convention) of each upnode-to-downnode line."""
    xs, ys, angles = [], [], []
    for coords in lines:
        line = LineString(coords)
        mid = line.interpolate(0.5, normalized=True)
        a = line.interpolate(0.49, normalized=True)
        b = line.interpolate(0.51, normalized=True)
        xs.append(mid.x)
        ys.append(mid.y)
        angles.append(math.atan2(b.y - a.y, b.x - a.x))
    return xs, ys, angles


def _overlay(obj, **css):
    """Pin a Panel object over the map at the given CSS offsets (top/left/right/bottom in px)."""
    obj.margin = 0
    obj.styles = {
        **(obj.styles or {}), "position": "absolute", "z-index": "10",
        **{k: f"{v}px" for k, v in css.items()},
    }
    if "xs-popup" in (obj.css_classes or []):
        make_collapsible(obj)
    return obj


def _card_styles(**extra):
    return {
        "background": "white", "border-radius": "12px", "padding": "12px 16px",
        "box-shadow": "0 2px 10px rgba(0,0,0,0.18)", **extra,
    }


_SIDEBAR_W = 260  # px; the map starts to the right of the Layers / Tools sidebar


def _panel_styles():
    """A flush sidebar panel (as opposed to a floating card)."""
    return {"background": "white", "padding": "8px 16px", "border-bottom": "1px solid #e5e7eb", "box-sizing": "border-box"}


# Tools > colour channels by: label -> (key, heading, CHANNEL column, unit, number format)
_COLOR_BY = {
    "Length": ("length", "Length", "LENGTH", " ft", "{:,.0f}"),
    "Manning's n": ("manning", "Manning's n", "MANNING", "", "{:.4f}"),
    "Dispersion": ("dispersion", "Dispersion", "DISPERSION", " ft\u00b2/s", "{:,.0f}"),
    "DX": ("dx", "DX", "DX", " ft", "{:,.0f}"),
}


# Tools > colormap: label -> (key, bokeh palette name); each is resampled to _N_CLASSES discrete colours.
_COLORMAPS = {
    "Viridis": ("viridis", "Viridis256"),
    "Plasma": ("plasma", "Plasma256"),
    "Inferno": ("inferno", "Inferno256"),
    "Cividis": ("cividis", "Cividis256"),
    "Turbo": ("turbo", "Turbo256"),
    "Spectral": ("spectral", "Spectral11"),
    "Red-Yellow-Blue": ("rdylbu", "RdYlBu11"),
    "Yellow-Orange-Red": ("ylorrd", "YlOrRd9"),
}
_N_CLASSES = 8


def _channel_color_scales(chans):
    """Return {key: {colormap key: (colour per channel, legend HTML)}} for the Tools colouring.

    Values fall into _N_CLASSES equal-width classes between their 2nd and 98th percentile (the first and last
    classes extend to the data minimum / maximum), so a few extreme channels do not wash out the rest.
    """
    from bokeh import palettes

    n = _N_CLASSES
    ramps = {ck: palettes.linear_palette(getattr(palettes, name), n) for ck, name in _COLORMAPS.values()}
    out = {}
    for key, heading, col, unit, fmt in _COLOR_BY.values():
        vals = chans[col].astype(float)
        vmin, vmax = float(vals.min()), float(vals.max())
        lo, hi = (float(v) for v in vals.quantile([0.02, 0.98]))
        edges = [lo + (hi - lo) * i / n for i in range(n + 1)]
        bins = [
            None if v != v else 0 if hi <= lo else min(max(int((v - lo) / (hi - lo) * n), 0), n - 1) for v in vals
        ]  # NaN (value not available) has no class
        bounds = [vmin] + edges[1:-1] + [vmax]
        constant = vmin == vmax  # every channel has the same value: one colour and one legend row
        out[key] = {}
        for ck, ramp in ramps.items():
            swatch = "<span style='width:22px;height:12px;background:{};border:1px solid #bbb;margin-right:8px'></span>"
            if constant:
                rows = f"<div style='display:flex;align-items:center;margin:1px 0'>{swatch.format(ramp[n // 2])}<span>{fmt.format(vmin)}</span></div>"
                colors = [ramp[n // 2] if v == v else _MISSING_COLOR for v in vals]
                note = "All channels have the same value."
            else:
                rows = "".join(
                    f"<div style='display:flex;align-items:center;margin:1px 0'>{swatch.format(ramp[i])}"
                    f"<span>{fmt.format(bounds[i])} \u2013 {fmt.format(bounds[i + 1])}</span></div>"
                    for i in range(n)
                )
                colors = [ramp[b] if b is not None else _MISSING_COLOR for b in bins]
                note = "Classes span the 2nd\u201398th percentile; the end classes reach the minimum and maximum."
            out[key][ck] = (colors, (
                "<div style='font-size:11px;color:#444;width:228px'>"
                f"<div style='font-weight:600;margin-bottom:2px'>{html.escape(heading)}{html.escape(unit)}</div>{rows}"
                f"<div style='color:#777;margin-top:3px'>{note}</div></div>"
            ))
    return out


# Switches the channel line colour to a precomputed per-channel colour column (or back to the plain colour).
_COLOR_BY_JS = """
const k = keys[prop.value] || null;
const m = cmaps[cmap.value];
const spec = k ? {field: 'c_' + k + '_' + m} : {value: base};
for (const g of [r.glyph, r.selection_glyph, r.nonselection_glyph]) {
  if (g && typeof g === 'object') g.line_color = spec;
}
legend.text = k ? htmls[k][m] : '';
"""


def _swatch(kind):
    if kind == "arrow":
        return pn.pane.HTML(
            f"<img src='{_ARROW_URL}' width='24' style='margin-top:2px'>", margin=(12, 4, 0, 0), width=30
        )
    if kind == "line":
        css = f"width:26px;height:4px;border-radius:2px;background:{_CHANNEL_COLOR}"
    elif kind == "diff_line":
        css = f"width:26px;height:5px;border-radius:2px;background:{_DIFF_COLOR}"
    elif kind == "diff_circle":
        css = f"width:9px;height:9px;border-radius:50%;border:2px solid {_DIFF_COLOR}"
    elif kind == "diff_square":
        css = f"width:12px;height:12px;background:{_DIFF_COLOR};margin:0 0 0 3px"
    elif kind == "diff_dashed":
        css = f"width:26px;height:0;border-top:3px dashed {_DIFF_COLOR};margin-top:6px"
    elif kind == "triangle":
        css = (
            "width:0;height:0;border-left:6px solid transparent;border-right:6px solid transparent;"
            f"border-bottom:10px solid {_BOUNDARY_COLOR};margin-top:1px"
        )
    elif kind in ("dicu", "other"):
        color = _SOURCE_DICU if kind == "dicu" else _SOURCE_OTHER
        css = f"width:8px;height:8px;border-radius:50%;background:{color};margin:1px 0 0 3px"
    elif kind == "diff_triangle":
        css = (
            "width:0;height:0;border-left:6px solid transparent;border-right:6px solid transparent;"
            f"border-bottom:10px solid {_DIFF_COLOR};margin-top:1px"
        )
    elif kind == "diff_dot":
        css = f"width:8px;height:8px;border-radius:50%;background:{_DIFF_COLOR};margin:1px 0 0 3px"
    elif kind == "pin":
        return pn.pane.HTML(f"<img src='{_PIN_URL}' height='18' style='margin-top:1px'>", margin=(11, 4, 0, 0), width=30)
    elif kind == "diff_pin":
        return pn.pane.HTML(f"<img src='{_PIN_RED_URL}' height='18' style='margin-top:1px'>", margin=(11, 4, 0, 0), width=30)
    elif kind == "gate":
        return pn.pane.HTML(f"<img src='{_GATE_URL}' height='16' style='margin-top:2px'>", margin=(11, 4, 0, 0), width=30)
    elif kind == "diff_gate":
        return pn.pane.HTML(f"<img src='{_GATE_RED_URL}' height='16' style='margin-top:2px'>", margin=(11, 4, 0, 0), width=30)
    elif kind == "reservoir":
        css = f"width:12px;height:12px;background:{_RESERVOIR_COLOR};margin:0 0 0 3px"
    elif kind == "dashed":
        css = f"width:26px;height:0;border-top:3px dashed {_RESERVOIR_COLOR};margin-top:6px"
    elif kind == "wq":
        css = f"width:8px;height:8px;border-radius:50%;background:{_WQ_COLOR};margin:1px 0 0 3px"
    else:
        css = f"width:9px;height:9px;border-radius:50%;border:2px solid {_NODE_COLOR}"
    return pn.pane.HTML(f"<div style='{css}'></div>", margin=(12, 4, 0, 0), width=30)


def _icon_button(icon):
    return pn.widgets.Button(icon=icon, button_type="light", width=44, height=44, margin=0)


def _missing_geometry(echo_file, chans, nodes):
    """Channel and node numbers of the echo file that have no feature in the GeoJSON files."""
    table = _load_echo(echo_file)["CHANNEL"]
    used_nodes = set(table["UPNODE"].astype(int)) | set(table["DOWNNODE"].astype(int))
    return {
        "channels": sorted(set(table["CHAN_NO"].astype(int)) - set(chans["CHAN_NO"])),
        "nodes": sorted(used_nodes - set(nodes["id"])),
    }


@functools.lru_cache(maxsize=4)
def _load_geo(path):
    """Read a GeoJSON in web-mercator, indexed by its integer feature id."""
    gdf = gpd.read_file(path).to_crs(epsg=3857)
    gdf.index = gdf["id"].astype(int).to_numpy()
    return gdf


def _geojson_only(echo_file, channel_geo, node_geo):
    """GeoJSON channels and nodes the echo file does not define, as ({xs, ys, chan}, {x, y, node}) columns."""
    table = _load_echo(echo_file)["CHANNEL"]
    used_nodes = set(table["UPNODE"].astype(int)) | set(table["DOWNNODE"].astype(int))
    chan_gdf, node_gdf = _load_geo(channel_geo), _load_geo(node_geo)
    chan_cols = {"xs": [], "ys": [], "chan": []}
    for chan in sorted(set(chan_gdf.index) - set(table["CHAN_NO"].astype(int))):
        coords = _line_coords(chan_gdf.geometry[chan])
        chan_cols["xs"].append([c[0] for c in coords])
        chan_cols["ys"].append([c[1] for c in coords])
        chan_cols["chan"].append(chan)
    node_cols = {"x": [], "y": [], "node": []}
    for node in sorted(set(node_gdf.index) - used_nodes):
        node_cols["x"].append(node_gdf.geometry[node].x)
        node_cols["y"].append(node_gdf.geometry[node].y)
        node_cols["node"].append(node)
    return chan_cols, node_cols


def _add_geojson_only_layers(p, chan_cols, node_cols):
    """Draw the GeoJSON channels and nodes missing from the echo file in gray, with a hover message each."""
    chan_r = p.multi_line(
        "xs", "ys", source=ColumnDataSource(chan_cols), line_width=3, line_color=_MISSING_COLOR,
    )
    node_r = p.scatter(
        "x", "y", source=ColumnDataSource(node_cols), size=10, fill_color="white", fill_alpha=0.6,
        line_color=_MISSING_COLOR, line_width=1.5,
    )
    p.add_tools(
        HoverTool(
            renderers=[chan_r], tooltips="channel @chan{0} in geojson but missing in dsm2 input", line_policy="nearest",
        ),
        HoverTool(renderers=[node_r], tooltips="node @node{0} in geojson but missing in dsm2 input"),
    )


def _geojson_only_warning(chan_cols, node_cols):
    """Warning text for GeoJSON channels and nodes missing from the echo file, or None."""
    parts = [
        f"{noun}{'s' * (len(ids) > 1)} {', '.join(map(str, ids))}"
        for noun, ids in (("channel", chan_cols["chan"]), ("node", node_cols["node"])) if ids
    ]
    return " and ".join(parts).capitalize() + " missing in dsm2 input" if parts else None


def _warning_card(messages):
    """A dismissible warning card, shown until the user closes it."""
    close = pn.widgets.Button(icon="x", button_type="light", width=30, height=30, margin=0)
    lines = "".join(f"<div style='margin-top:2px'>{html.escape(m)}</div>" for m in messages)
    card = pn.Column(
        pn.Row(
            pn.pane.HTML("<b style='color:#b26a00'>Warning</b>", margin=(4, 0, 0, 0)), pn.HSpacer(), close, margin=0,
        ),
        pn.pane.HTML(f"<div style='font-size:12px;color:#333;max-width:300px'>{lines}</div>", margin=0),
        width=340, styles=_card_styles(padding="6px 10px", **{"border-left": "4px solid #f5a623", "border-radius": "8px"}),
    )
    close.js_on_click(args=dict(card=card), code="card.visible = false;")
    return card


def _wq_info(bc_rows, other_rows):
    """Hover text (HTML) for the node concentration inputs of one node."""
    text = ""
    for title, rows in (("Water quality input (boundary)", bc_rows), ("Water quality input", other_rows)):
        if rows:
            lines = "".join(f"<br>&nbsp;&nbsp;{html.escape(r['kind'])} \u2014 {html.escape(r['name'])}" for r in rows)
            text += f"<br><b>{title}:</b>{lines}"
    return text


def build_input_viewer(echo_file, channel_geo=None, node_geo=None, scenario_file=None, water_quality=False):
    """Build the dashboard template for the channel/node viewer; a scenario file adds the Compare tab.

    ``water_quality`` reads the echo file of a qual (or GTM) run and adds the Node Concentration layer.
    """
    chans, nodes = _load_network(
        echo_file, channel_geo or _DEFAULT_CHANNEL_GEO, node_geo or _DEFAULT_NODE_GEO
    )
    geo_only = _geojson_only(echo_file, channel_geo or _DEFAULT_CHANNEL_GEO, node_geo or _DEFAULT_NODE_GEO)

    lines = [_line_coords(g) for g in chans.geometry]
    lines = _orient_lines(lines, chans, nodes)
    chan_data = {col: chans[col].tolist() for col, _, _, _ in _INFO_FIELDS}
    chan_data["xs"] = [[c[0] for c in ln] for ln in lines]
    chan_data["ys"] = [[c[1] for c in ln] for ln in lines]
    color_scales = _channel_color_scales(chans)
    for key, by_map in color_scales.items():
        for ck, (colors, _) in by_map.items():
            chan_data[f"c_{key}_{ck}"] = colors
    chan_src = ColumnDataSource(chan_data)
    node_src = ColumnDataSource(
        {"x": nodes.geometry.x.tolist(), "y": nodes.geometry.y.tolist(), "node": nodes["id"].tolist()}
    )
    sel_line_src = ColumnDataSource({"xs": [], "ys": []})

    # Explicit ranges (not DataRange1d): scripted start/end changes are ignored by auto-ranged axes.
    minx, miny, maxx, maxy = chans.total_bounds
    padx, pady = (maxx - minx) * 0.12, (maxy - miny) * 0.12
    home_x, home_y = (minx - padx, maxx + padx), (miny - pady, maxy + pady)

    # QGIS-like navigation: left-drag pans, wheel zooms about the cursor in coarse steps.
    pan = PanTool()
    wheel = WheelZoomTool(speed=1 / 250)
    p = figure(
        x_axis_type="mercator", y_axis_type="mercator",
        x_range=Range1d(*home_x), y_range=Range1d(*home_y),
        tools=[pan, wheel, BoxZoomTool()],
        active_drag=pan, active_scroll=wheel,
        match_aspect=True, sizing_mode="stretch_both",
        toolbar_location=None, min_border=0,
        outline_line_color=None,
    )
    p.axis.visible = False
    p.grid.visible = False
    p.add_tile(_TILES)
    _add_geojson_only_layers(p, *geo_only)

    chan_r = p.multi_line(
        "xs", "ys", source=chan_src, line_width=3, line_color=_CHANNEL_COLOR,
        selection_line_color=_CHANNEL_COLOR, nonselection_line_alpha=1.0,
    )
    # Hover highlight is drawn by the page script so a node under the cursor can suppress it.
    hover_src = ColumnDataSource({"xs": [], "ys": []})
    hover_r = p.multi_line("xs", "ys", source=hover_src, line_width=5, line_color=_BLUE)
    # Soft glow underneath the bold selected-channel line.
    glow_outer = p.multi_line("xs", "ys", source=sel_line_src, line_width=22, line_color=_SELECT_COLOR, line_alpha=0.15)
    glow_inner = p.multi_line("xs", "ys", source=sel_line_src, line_width=13, line_color=_SELECT_COLOR, line_alpha=0.3)
    sel_r = p.multi_line("xs", "ys", source=sel_line_src, line_width=6, line_color=_SELECT_COLOR)
    ax, ay, aangle = _arrow_data(lines)
    arrow_src = ColumnDataSource({"x": ax, "y": ay, "angle": aangle, "url": [_ARROW_URL] * len(ax)})
    arrow_r = p.image_url(
        url="url", x="x", y="y", w=_ARROW_SIZE[0], h=_ARROW_SIZE[1], angle="angle",
        anchor="center", w_units="screen", h_units="screen", source=arrow_src,
    )
    res_cols, conn_cols = _build_reservoirs(echo_file, nodes)
    res_flow_rows = _load_reservoir_source_rows(echo_file)
    res_cols["src"] = [n in res_flow_rows for n in res_cols["name"]]  # reservoirs with SOURCE_FLOW_RESERVOIR rows
    conn_src = ColumnDataSource(conn_cols)
    conn_r = p.multi_line(
        "xs", "ys", source=conn_src, line_width=2.5, line_color=_RESERVOIR_COLOR, line_dash="dashed",
    )
    node_r = p.scatter(
        "x", "y", source=node_src, size=10, fill_color="white", fill_alpha=0.6,
        line_color=_NODE_COLOR, line_width=1.5,
    )
    # Smaller than the node circle so the channel node stays visible around the triangle.
    node_pos = {n: (x, y) for n, x, y in zip(nodes["id"], nodes.geometry.x, nodes.geometry.y)}
    src_rows = {n: r for n, r in _load_source_rows(echo_file).items() if n in node_pos}
    wq_rows = {n: r for n, r in _load_node_concentrations(echo_file).items() if n in node_pos} if water_quality else {}
    wq_bc_names = _load_wq_boundary_nodes(echo_file) if water_quality else {}
    wq_bc_rows, wq_other_rows = {}, {}
    for n, rows in wq_rows.items():
        bc, other = _split_wq_rows(rows, wq_bc_names.get(n))
        if bc:
            wq_bc_rows[n] = bc
        if other:
            wq_other_rows[n] = other
    wq_nodes = sorted(wq_rows)

    def _wq_glyph(nodes_, **style):
        return p.scatter(
            "x", "y", source=ColumnDataSource({"x": [node_pos[n][0] for n in nodes_], "y": [node_pos[n][1] for n in nodes_]}),
            **style,
        )

    # Boundary nodes use the purple triangle of the hydro viewer's boundary nodes; the other nodes are small gray dots
    # inside the node circles, like the source-flow dots of the hydro viewer. Where a node has both, the dot lies under
    # the triangle, so hiding the boundary layer still shows the other input.
    wq_r = _wq_glyph(sorted(wq_other_rows), size=6, fill_color=_WQ_COLOR, line_alpha=0)
    wq_b_r = _wq_glyph(
        sorted(wq_bc_rows), marker="triangle", size=6, fill_color=_BOUNDARY_COLOR, line_color=_BOUNDARY_COLOR,
        line_width=1,
    )
    # Ring marking the node whose water quality window is open.
    wq_sel_src = ColumnDataSource({"x": [], "y": [], "color": []})
    p.scatter(
        "x", "y", source=wq_sel_src, size=26, fill_color="color", fill_alpha=0.15, line_color="color", line_width=3,
    )

    def _source_info(node):
        rows = src_rows.get(node)
        if not rows:
            return ""
        n_dicu = sum(r["group"] == "DICU" for r in rows)
        return f"<br><b>Source flow:</b> {n_dicu} DICU, {len(rows) - n_dicu} other"

    def _node_info(node):
        return _source_info(node) + (_wq_info(wq_bc_rows.get(node), wq_other_rows.get(node)) if node in wq_rows else "")

    def _source_dots(group):
        ns = sorted(n for n, rows in src_rows.items() if any(r["group"] == group for r in rows))
        return ColumnDataSource(
            {"x": [node_pos[n][0] for n in ns], "y": [node_pos[n][1] for n in ns], "node": ns}
        )

    # Small grey dots inside the node circles; the dark "other" dot sits inside the larger DICU one.
    dicu_r = p.scatter("x", "y", source=_source_dots("DICU"), size=6, fill_color=_SOURCE_DICU, line_alpha=0)
    other_r = p.scatter("x", "y", source=_source_dots("Other"), size=4, fill_color=_SOURCE_OTHER, line_alpha=0)
    src_sel_src = ColumnDataSource({"x": [], "y": []})
    src_ring = p.scatter(
        "x", "y", source=src_sel_src, size=24, fill_color=_SOURCE_OTHER, fill_alpha=0.12,
        line_color=_SOURCE_OTHER, line_width=3,
    )

    # Output locations: one pin per (channel, distance), placed along the channel from the upnode.
    chan_geom = {int(n): LineString(ln) for n, ln in zip(chans["CHAN_NO"], lines)}
    chan_length = dict(zip(chans["CHAN_NO"].astype(int), chans["LENGTH"]))
    out_x, out_y, out_label = [], [], []
    for names, chan, dist in _load_output_locations(echo_file):
        if chan not in chan_geom:
            continue
        length = float(chan_length[chan])
        dist_ft = length if dist is None else dist
        pt = chan_geom[chan].interpolate(min(max(dist_ft / length, 0.0), 1.0), normalized=True)
        out_x.append(pt.x)
        out_y.append(pt.y)
        out_label.append(f"{names} \u2014 channel {chan} @ {dist_ft:,.0f} ft")
    out_src = ColumnDataSource({"x": out_x, "y": out_y, "url": [_PIN_URL] * len(out_x)})
    out_r = p.image_url(
        url="url", x="x", y="y", w=6, h=9, anchor="bottom_center",
        w_units="screen", h_units="screen", source=out_src,
    )
    out_hit_src = ColumnDataSource({"x": out_x, "y0": out_y, "y": out_y, "label": out_label})
    out_hit = p.scatter("x", "y", source=out_hit_src, size=13, fill_alpha=0, line_alpha=0)
    out_size_cb = CustomJS(
        args=dict(
            p=p, rend=out_r, hit=out_hit, hit_src=out_hit_src,
            home_w=home_x[1] - home_x[0], home_h=home_y[1] - home_y[0],
        ),
        code=_OUTPUT_SIZE_JS,
    )
    for rng in (p.x_range, p.y_range):
        rng.js_on_change("start", out_size_cb)
        rng.js_on_change("end", out_size_cb)
    p.js_on_change("inner_width", out_size_cb)

    # Gates: channel gates sit beside their node along the channel, reservoir gates sit on the node.
    chan_pos = {int(n): i for i, n in enumerate(chans["CHAN_NO"])}
    gate_c, gate_r = {}, {}
    for name, obj, ident, node in _load_gates(echo_file):
        if obj == "channel" and ident.isdigit() and int(ident) in chan_pos:
            ci = chan_pos[int(ident)]
            ln = lines[ci]
            up, down = int(chans["UPNODE"].iloc[ci]), int(chans["DOWNNODE"].iloc[ci])
            if node == up:
                (x0, y0), (x1, y1) = ln[0][:2], ln[1][:2]
            elif node == down:
                (x0, y0), (x1, y1) = ln[-1][:2], ln[-2][:2]
            else:
                continue
            norm = math.hypot(x1 - x0, y1 - y0) or 1.0
            rec = gate_c.setdefault((ci, node), {
                "nx": x0, "ny": y0, "dx": (x1 - x0) / norm, "dy": (y1 - y0) / norm,
                "chan": int(ident), "up": up, "down": down, "ci": ci, "node": node, "names": [],
            })
            rec["names"].append(name)
        elif obj == "reservoir" and node in node_pos:
            gate_r.setdefault(node, []).append((name, ident))
    gate_c_recs = list(gate_c.values())
    gate_c_src = ColumnDataSource({
        "x": [r["nx"] for r in gate_c_recs], "y": [r["ny"] for r in gate_c_recs],
        "nx": [r["nx"] for r in gate_c_recs], "ny": [r["ny"] for r in gate_c_recs],
        "dx": [r["dx"] for r in gate_c_recs], "dy": [r["dy"] for r in gate_c_recs],
        "chan": [r["chan"] for r in gate_c_recs], "up": [r["up"] for r in gate_c_recs],
        "down": [r["down"] for r in gate_c_recs], "ci": [r["ci"] for r in gate_c_recs],
        "name": [", ".join(r["names"]) for r in gate_c_recs],
        "url": [_GATE_URL] * len(gate_c_recs),
    })
    res_nodes = sorted(gate_r)
    gate_r_src = ColumnDataSource({
        "x": [node_pos[n][0] for n in res_nodes], "y": [node_pos[n][1] for n in res_nodes],
        "node": res_nodes, "name": [", ".join(n for n, _ in gate_r[k]) for k in res_nodes],
        "info": [_node_info(n) for n in res_nodes], "url": [_GATE_URL] * len(res_nodes),
    })
    # Red glow behind (and outline around) the gate whose window is open, like the selected channel.
    gate_sel_src = ColumnDataSource({"i": [], "k": [], "x": [], "y": []})
    gate_glow = [
        p.rect(
            "x", "y", width=40, height=30, width_units="screen", height_units="screen", source=gate_sel_src,
            fill_color=_SELECT_COLOR, fill_alpha=alpha, line_alpha=0,
        )
        for alpha in (0.15, 0.3)
    ]
    gate_images = []
    for gsrc in (gate_c_src, gate_r_src):
        gate_images.append(p.image_url(
            url="url", x="x", y="y", w=16, h=10, anchor="center",
            w_units="screen", h_units="screen", source=gsrc,
        ))
    gate_c_r, gate_r_r = gate_images
    gate_line = p.rect(
        "x", "y", width=20, height=14, width_units="screen", height_units="screen", source=gate_sel_src,
        fill_alpha=0, line_color=_SELECT_COLOR, line_width=3,
    )
    gate_c_hit = p.scatter("x", "y", source=gate_c_src, marker="square", size=18, fill_alpha=0, line_alpha=0)
    gate_r_hit = p.scatter("x", "y", source=gate_r_src, marker="square", size=18, fill_alpha=0, line_alpha=0)
    gate_size_cb = CustomJS(
        args=dict(
            p=p, rc=gate_c_r, rr=gate_r_r, hc=gate_c_hit, hr=gate_r_hit, sc=gate_c_src, sr=gate_r_src,
            gouter=gate_glow[0], ginner=gate_glow[1], gline=gate_line, gsel=gate_sel_src,
            home_w=home_x[1] - home_x[0], home_h=home_y[1] - home_y[0],
        ),
        code=_GATE_SIZE_JS,
    )
    for rng in (p.x_range, p.y_range):
        rng.js_on_change("start", gate_size_cb)
        rng.js_on_change("end", gate_size_cb)
    p.js_on_change("inner_width", gate_size_cb)
    gate_sel_src.js_on_change(
        "data", CustomJS(args=dict(gsel=gate_sel_src, sc=gate_c_src, sr=gate_r_src), code=_GATE_SEL_JS)
    )

    # Reservoirs (points) with a dashed line to each channel node they connect to.
    res_src = ColumnDataSource(res_cols)
    # Ring around the reservoir whose window is open (drawn under the icon).
    res_sel_src = ColumnDataSource({"x": [], "y": []})
    res_ring = p.scatter(
        "x", "y", source=res_sel_src, size=30, fill_color=_RESERVOIR_COLOR, fill_alpha=0.15,
        line_color=_RESERVOIR_COLOR, line_width=3,
    )
    res_r = p.scatter(
        "x", "y", source=res_src, marker="square", size=14, fill_color=_RESERVOIR_COLOR, line_color="white", line_width=1,
    )
    res_hit = p.scatter("x", "y", source=res_src, marker="square", size=15, fill_alpha=0, line_alpha=0)
    # Dots at the corner of each reservoir icon, as on nodes: light grey for DICU source flows with a smaller
    # dark grey one inside for other source flows, at the same fixed sizes as the node dots.
    def _corner_dots(group):
        idx = [i for i, n in enumerate(res_cols["name"]) if any(r["group"] == group for r in res_flow_rows.get(n, []))]
        xs, ys = [res_cols["x"][i] for i in idx], [res_cols["y"][i] for i in idx]
        return ColumnDataSource({"x0": xs, "y0": ys, "x": list(xs), "y": list(ys)})

    res_dicu_src, res_dot_src = _corner_dots("DICU"), _corner_dots("Other")
    res_dicu_dot = p.scatter(
        "x", "y", source=res_dicu_src, size=6, fill_color=_SOURCE_DICU, line_color=_SOURCE_OTHER, line_width=0.5,
    )
    res_dot = p.scatter(
        "x", "y", source=res_dot_src, size=4, fill_color=_SOURCE_OTHER, line_alpha=0,
    )
    # Each dot follows the Reservoirs layer and its own Source Flow layer.
    for dot_r, layer_r in ((res_dot, other_r), (res_dicu_dot, dicu_r)):
        vis_cb = CustomJS(args=dict(dot=dot_r, res=res_r, layer=layer_r), code="dot.visible = res.visible && layer.visible;")
        res_r.js_on_change("visible", vis_cb)
        layer_r.js_on_change("visible", vis_cb)
    res_size_cb = CustomJS(
        args=dict(
            p=p, rend=res_r, hit=res_hit, ring=res_ring, dots=res_dot_src, dicu_dots=res_dicu_src,
            home_w=home_x[1] - home_x[0], home_h=home_y[1] - home_y[0],
        ),
        code=_RES_SIZE_JS,
    )
    for rng in (p.x_range, p.y_range):
        rng.js_on_change("start", res_size_cb)
        rng.js_on_change("end", res_size_cb)
    p.js_on_change("inner_width", res_size_cb)
    bc_rows = {n: r for n, r in _load_boundary_rows(echo_file).items() if n in node_pos}
    bnd_nodes = sorted(bc_rows)
    bnd_src = ColumnDataSource({
        "x": [node_pos[n][0] for n in bnd_nodes], "y": [node_pos[n][1] for n in bnd_nodes],
        "node": bnd_nodes,
        "label": [", ".join(f"{r['name']} ({r['kind']})" for r in bc_rows[n]) for n in bnd_nodes],
        "info": [_source_info(n) for n in bnd_nodes],
    })
    # Ring marking the BC node whose data window is open.
    bc_sel_src = ColumnDataSource({"x": [], "y": []})
    bc_ring = p.scatter(
        "x", "y", source=bc_sel_src, size=26, fill_color=_BOUNDARY_COLOR, fill_alpha=0.15,
        line_color=_BOUNDARY_COLOR, line_width=3,
    )
    bnd_r = p.scatter(
        "x", "y", source=bnd_src, marker="triangle", size=6, fill_color=_BOUNDARY_COLOR,
        line_color=_BOUNDARY_COLOR, line_width=1,
    )
    # Transparent, larger hit target so the tiny triangle is easy to hover and right-click.
    bnd_hit = p.scatter("x", "y", source=bnd_src, size=16, fill_alpha=0, line_alpha=0)
    # BC nodes get only the boundary tooltip, so the plain node tooltip hits non-BC nodes only;
    # reservoir-gate nodes are also skipped because the gate tooltip already shows the node.
    plain = [(n, x, y) for n, (x, y) in node_pos.items() if n not in bc_rows and n not in gate_r]
    node_hit_src = ColumnDataSource({
        "x": [x for _, x, _ in plain], "y": [y for _, _, y in plain], "node": [n for n, _, _ in plain],
        "info": [_node_info(n) for n, _, _ in plain],
    })
    node_hit = p.scatter("x", "y", source=node_hit_src, size=10, fill_alpha=0, line_alpha=0)
    xs_src = ColumnDataSource({"x": [], "y": [], "angle": [], "color": []})
    p.scatter(
        "x", "y", source=xs_src, marker="dash", size=26, angle="angle",
        line_color="color", line_width=4,
    )

    # Right-click menu: Bokeh has no right-click glyph event, so a small DOM menu is installed
    # (lazily, on first mouse move) and reads the channel currently under the cursor.
    req_src = ColumnDataSource({"kind": [""], "idx": [-1], "n": [0]})
    fit_div = Div(text="", visible=False)  # carries the target extent to the browser as JSON
    fit_div.js_on_change("text", CustomJS(args=dict(p=p, reserve=POPUP_WIDTH + 100), code=_FIT_LEFT_JS))
    p.context_menu = Menu(items=[])  # suppress Bokeh's default tool menu
    # fit_div is only reachable by the browser if some model references it.
    p.js_on_event(
        MouseMove,
        CustomJS(
            args=dict(
                p=p, src=chan_src, bsrc=bnd_src, nsrc=node_hit_src, hsrc=hover_src, osrc=out_hit_src,
                gcs=gate_c_src, grs=gate_r_src, rsrc=res_src, cnsrc=conn_src,
                srcnodes=sorted(src_rows), wqnodes=sorted(wq_other_rows), wqbnodes=sorted(wq_bc_rows), chanmenu=not water_quality, objmenu=not water_quality,
                req=req_src, fit=fit_div,
            ),
            code=_CONTEXT_MENU_JS + _DRAG_JS,
        ),
    )
    p.add_tools(
        TapTool(renderers=[chan_r]),
        HoverTool(renderers=[chan_r], tooltips=None),  # inspection only; the tooltip is drawn in JS
        HoverTool(renderers=[out_hit], tooltips=None),  # inspection only; the tooltip is drawn in JS
        HoverTool(
            renderers=[gate_c_hit],
            tooltips="<b>Channel:</b> @chan<br><b>Up \u2192 Down:</b> @up \u2192 @down<br><b>Gate:</b> @name",
        ),
        HoverTool(renderers=[gate_r_hit], tooltips="<b>Node:</b> @node<br><b>Gate:</b> @name@info{safe}"),
        HoverTool(renderers=[res_hit], tooltips="@info{safe}"),
        HoverTool(renderers=[conn_r], tooltips=None),  # inspection only; the tooltip is drawn in JS
        HoverTool(renderers=[node_hit], tooltips=None),  # tooltip drawn in JS
        HoverTool(renderers=[bnd_hit], tooltips=None),  # tooltip drawn in JS
    )

    # --- Channel information card -------------------------------------------------
    info_body = pn.pane.HTML("", margin=0, width=288)
    close_btn = pn.widgets.Button(name="✕", button_type="light", width=32, height=32, margin=0)
    title = pn.pane.HTML(
        f"<span style='color:{_BLUE};font-weight:600;letter-spacing:.5px;font-size:15px'>"
        "CHANNEL INFORMATION</span>",
        margin=(6, 0, 0, 0),
    )
    info_card = pn.Column(
        pn.Row(title, pn.HSpacer(), close_btn, margin=0), info_body,
        width=320, visible=False, styles=_card_styles(),
    )
    _overlay(info_card, top=16, right=76)

    def _on_select(attr, old, new):
        if not new:
            sel_line_src.data = {"xs": [], "ys": []}
            info_card.visible = False
            return
        i = new[0]
        row = {col: chan_src.data[col][i] for col, _, _, _ in _INFO_FIELDS}
        rows = "".join(
            "<tr style='border-bottom:1px solid #e5e7eb'>"
            f"<td style='padding:9px 0;color:#222'>{html.escape(label)}</td>"
            f"<td style='padding:9px 0;text-align:right;color:{_BLUE};font-weight:500'>"
            f"{'n/a' if row[col] != row[col] else fmt.format(int(row[col]) if fmt.endswith('d}') else row[col]) + unit}</td></tr>"
            for col, label, fmt, unit in _INFO_FIELDS
        )
        info_body.object = f"<table style='width:100%;border-collapse:collapse'>{rows}</table>"
        sel_line_src.data = {"xs": [chan_src.data["xs"][i]], "ys": [chan_src.data["ys"][i]]}
        info_card.visible = True

    chan_src.selected.on_change("indices", _on_select)
    close_btn.on_click(lambda _: setattr(chan_src.selected, "indices", []))

    # --- Cross-section pop-up -----------------------------------------------------
    xs_tables = _load_xsections(echo_file)
    line_geoms = [LineString(c) for c in lines]
    state = {"ci": 0, "dists": [], "n": 0}

    def _fit(x0, x1, y0, y1, reserve=None):
        """Frame an extent; ``reserve`` is the pixel width to keep clear on the right (default: pop-up width)."""
        state["n"] += 1  # nonce so an identical extent still fires a change event
        fit_div.text = json.dumps([x0, x1, y0, y1, state["n"], reserve])

    def _set_markers(selected):
        line = line_geoms[state["ci"]]
        pts, angles = [], []
        for d in state["dists"]:
            pts.append(line.interpolate(d, normalized=True))
            a = line.interpolate(max(d - 0.01, 0), normalized=True)
            b = line.interpolate(min(d + 0.01, 1), normalized=True)
            # A dash marker is horizontal at angle 0; turn it perpendicular to the channel.
            angles.append(math.atan2(b.y - a.y, b.x - a.x) + math.pi / 2)
        xs_src.data = {
            "x": [pt.x for pt in pts], "y": [pt.y for pt in pts], "angle": angles,
            "color": [_BLUE if k == selected else _XS_GREEN for k in range(len(pts))],
        }

    def _highlight(ci):
        if ci is None:
            sel_line_src.data = {"xs": [], "ys": []}
        else:
            sel_line_src.data = {"xs": [chan_src.data["xs"][ci]], "ys": [chan_src.data["ys"][ci]]}

    def _close_popup():
        xs_src.data = {"x": [], "y": [], "angle": [], "color": []}
        picked = chan_src.selected.indices
        _highlight(picked[0] if picked else None)

    def _zoom_location(k):
        line = line_geoms[state["ci"]]
        pt = line.interpolate(state["dists"][k], normalized=True)
        half = max(line.length * 0.3, 1200)
        _fit(pt.x - half, pt.x + half, pt.y - half, pt.y + half)

    def _zoom_all():
        x0, y0, x1, y1 = line_geoms[state["ci"]].bounds
        pad = max(x1 - x0, y1 - y0, 1500) * 0.5
        _fit(x0 - pad, x1 + pad, y0 - pad, y1 + pad)

    popup = XSectionPopup(
        on_select=_set_markers, on_zoom_location=_zoom_location, on_zoom_all=_zoom_all,
        on_close=_close_popup,
        max_items=max((t["DIST"].nunique() for t in xs_tables.values()), default=1),
    )
    popup_panel = _overlay(popup.panel, top=16, right=76)
    popup_panel.styles = {**popup_panel.styles, "z-index": "20"}

    oprules, oprule_series = _load_oprules(echo_file)
    rule_section = RuleSection(oprule_series, lambda row: _read_bc_series(echo_file, row["file"], row["path"]))

    def _flow_rules(row):
        """Operating rules that set this boundary / source flow; their charts skip the series already plotted."""
        view = summarise_ext_flow(oprules, row["name"])
        return rule_section.layout(view, skip=(row["file"], row["path"])) if view["devices"] else []

    bc_popup = BCPopup(
        on_close=lambda: setattr(bc_sel_src, "data", {"x": [], "y": []}),
        load_series=lambda row: _read_bc_series(echo_file, row["file"], row["path"]),
        rules_for=_flow_rules,
    )
    bc_panel = _overlay(bc_popup.panel, top=16, right=76)
    bc_panel.styles = {**bc_panel.styles, "z-index": "20"}

    src_popup = BCPopup(
        on_close=lambda: [
            setattr(src_sel_src, "data", {"x": [], "y": []}), setattr(res_sel_src, "data", {"x": [], "y": []}),
        ],
        load_series=lambda row: _read_bc_series(echo_file, row["file"], row["path"]),
        title="SOURCE FLOW", input_label="Source flow input", rules_for=_flow_rules,
    )
    src_panel = _overlay(src_popup.panel, top=16, right=76)
    src_panel.styles = {**src_panel.styles, "z-index": "20"}

    wq_popup = BCPopup(
        on_close=lambda: setattr(wq_sel_src, "data", {"x": [], "y": [], "color": []}),
        load_series=lambda row: _read_bc_series(echo_file, row["file"], row["path"], constant_units=""),
        title="WATER QUALITY", input_label="Node concentration input",
    )
    wq_panel = _overlay(wq_popup.panel, top=16, right=76)
    wq_panel.styles = {**wq_panel.styles, "z-index": "20"}

    gate_devices = _load_gate_devices(echo_file)
    gate_popup = GatePopup(
        on_close=lambda: setattr(gate_sel_src, "data", {"i": [], "k": [], "x": [], "y": []}),
        load_devices=lambda name: gate_devices.get(name, ([], [])),
        load_rules=lambda name: summarise_gate(oprules, name),
        rule_section=rule_section,
    )
    gate_panel = _overlay(gate_popup.panel, top=16, right=76)
    gate_panel.styles = {**gate_panel.styles, "z-index": "20"}

    res_props = _load_reservoir_props(echo_file)
    res_popup = ReservoirPopup(on_close=lambda: setattr(res_sel_src, "data", {"x": [], "y": []}))
    res_panel = _overlay(res_popup.panel, top=16, right=76)
    res_panel.styles = {**res_panel.styles, "z-index": "20"}

    popups = [popup, bc_popup, src_popup, gate_popup, res_popup, wq_popup]

    def _close_others(keep):
        for other in popups:
            if other is not keep and other.panel.visible:
                other.hide()

    def _open_request(attr, old, new):
        idx = int(new["idx"][0])
        kind = new["kind"][0]
        if idx < 0:
            return
        if kind == "bc":
            node = int(bnd_src.data["node"][idx])
            _close_others(bc_popup)
            x, y = node_pos[node]
            bc_sel_src.data = {"x": [x], "y": [y]}
            bc_popup.show(node, bc_rows[node])
            half = 6000
            _fit(x - half, x + half, y - half, y + half)
            return
        if kind == "src":
            node = idx  # for source flows the request carries the node number itself
            _close_others(src_popup)
            x, y = node_pos[node]
            src_sel_src.data = {"x": [x], "y": [y]}
            res_sel_src.data = {"x": [], "y": []}  # the window may have been showing a reservoir's flows
            src_popup.show(node, src_rows[node])
            half = 3000
            _fit(x - half, x + half, y - half, y + half)
            return
        if kind in ("wq", "wqb"):
            node = idx  # the request carries the node number itself
            _close_others(wq_popup)
            x, y = node_pos[node]
            boundary = kind == "wqb"
            wq_sel_src.data = {"x": [x], "y": [y], "color": [_BOUNDARY_COLOR if boundary else _WQ_COLOR]}
            both = node in wq_bc_rows and node in wq_other_rows
            place = f"NODE {node} ({'BOUNDARY' if boundary else 'OTHER'})" if both else None
            wq_popup.show(node, (wq_bc_rows if boundary else wq_other_rows)[node], place=place)
            half = 6000
            _fit(x - half, x + half, y - half, y + half)
            return
        if kind in ("res", "ressrc"):
            name = res_src.data["name"][idx]
            x, y = res_src.data["x"][idx], res_src.data["y"][idx]
            if kind == "res":
                _close_others(res_popup)
                res_popup.show(res_props[name])
            else:
                _close_others(src_popup)
                src_popup.show(None, res_flow_rows[name], place=f"RESERVOIR {name}")
            res_sel_src.data = {"x": [x], "y": [y]}
            # Frame the reservoir together with the ends of its connection lines.
            xs, ys = [x], [y]
            for cname, cx, cy in zip(conn_src.data["name"], conn_src.data["xs"], conn_src.data["ys"]):
                if cname == name:
                    xs += list(cx)
                    ys += list(cy)
            pad = max(max(xs) - min(xs), max(ys) - min(ys), 3000) * 0.5
            _fit(min(xs) - pad, max(xs) + pad, min(ys) - pad, max(ys) + pad)
            return
        if kind in ("gatec", "gater"):
            _close_others(gate_popup)
            if kind == "gatec":
                rec = gate_c_recs[idx]
                x, y = rec["nx"], rec["ny"]
                rows = [
                    {"name": n, "kind": "Channel", "where": rec["chan"], "node": rec["node"]}
                    for n in rec["names"]
                ]
            else:
                node = res_nodes[idx]
                x, y = node_pos[node]
                rows = [{"name": n, "kind": "Reservoir", "where": r, "node": node} for n, r in gate_r[node]]
            gate_popup.show(rows)
            gate_sel_src.data = {"i": [idx], "k": [0 if kind == "gatec" else 1], "x": [x], "y": [y]}
            half = 3000
            _fit(x - half, x + half, y - half, y + half)
            return
        _close_others(popup)
        ci = idx
        chan_no = int(chan_src.data["CHAN_NO"][ci])
        xs = xs_tables.get(chan_no, pd.DataFrame(columns=["CHAN_NO", "DIST", "ELEV", "AREA", "WIDTH", "WET_PERIM"]))
        state["ci"] = ci
        state["dists"] = sorted(xs["DIST"].unique())
        popup.show({col: chan_src.data[col][ci] for col, _, _, _ in _INFO_FIELDS}, xs)
        _highlight(ci)
        _zoom_all()

    req_src.on_change("data", _open_request)

    # --- Layers card ----------------------------------------------------------------
    chan_cb = pn.widgets.Checkbox(name="Channels", value=True, margin=(8, 0))
    node_cb = pn.widgets.Checkbox(name="Channel Nodes", value=True, margin=(8, 0))
    dir_cb = pn.widgets.Checkbox(name="Channel Direction", value=True, margin=(8, 0))
    bnd_cb = pn.widgets.Checkbox(name="Boundary Nodes", value=True, margin=(8, 0))
    dicu_cb = pn.widgets.Checkbox(name="Source Flow (DICU)", value=True, margin=(8, 0))
    other_cb = pn.widgets.Checkbox(name="Source Flow (other)", value=True, margin=(8, 0))
    out_cb = pn.widgets.Checkbox(name="Output Locations", value=True, margin=(8, 0))
    wq_cb = pn.widgets.Checkbox(name="Water Quality (other)", value=True, margin=(8, 0))
    wq_b_cb = pn.widgets.Checkbox(name="Water Quality (boundary)", value=True, margin=(8, 0))
    gate_cb = pn.widgets.Checkbox(name="Hydraulic Structures", value=True, margin=(8, 0))
    res_cb = pn.widgets.Checkbox(name="Reservoirs", value=True, margin=(8, 0))
    conn_cb = pn.widgets.Checkbox(name="Reservoir Connections", value=True, margin=(8, 0))
    chan_cb.jslink(chan_r, value="visible")
    chan_cb.jslink(hover_r, value="visible")
    chan_cb.jslink(sel_r, value="visible")
    chan_cb.jslink(glow_inner, value="visible")
    chan_cb.jslink(glow_outer, value="visible")
    node_cb.jslink(node_r, value="visible")
    if water_quality:
        wq_cb.jslink(wq_r, value="visible")
        wq_b_cb.jslink(wq_b_r, value="visible")
        # The node tooltip also carries the water quality inputs, so it stays while any of these layers is shown.
        for cb in (node_cb, wq_cb, wq_b_cb):
            cb.jscallback(
                value="hit.visible = nodes.value || wq.value || wqb.value;",
                args=dict(hit=node_hit, nodes=node_cb, wq=wq_cb, wqb=wq_b_cb),
            )
    else:
        node_cb.jslink(node_hit, value="visible")
    dir_cb.jslink(arrow_r, value="visible")
    bnd_cb.jslink(bnd_r, value="visible")
    bnd_cb.jslink(bnd_hit, value="visible")
    bnd_cb.jslink(bc_ring, value="visible")
    dicu_cb.jslink(dicu_r, value="visible")
    other_cb.jslink(other_r, value="visible")
    out_cb.jslink(out_r, value="visible")
    out_cb.jslink(out_hit, value="visible")
    for gate_glyph in (gate_c_r, gate_r_r, gate_c_hit, gate_r_hit, *gate_glow, gate_line):
        gate_cb.jslink(gate_glyph, value="visible")
    res_cb.jslink(res_r, value="visible")
    res_cb.jslink(res_hit, value="visible")
    res_cb.jslink(res_ring, value="visible")
    conn_cb.jslink(conn_r, value="visible")

    collapse_btn = pn.widgets.Button(icon="chevron-up", button_type="light", width=36, height=36, margin=0)
    if water_quality:
        layer_rows = [
            pn.Row(chan_cb, pn.HSpacer(), _swatch("line"), margin=0),
            pn.Row(node_cb, pn.HSpacer(), _swatch("circle"), margin=0),
            pn.Row(dir_cb, pn.HSpacer(), _swatch("arrow"), margin=0),
            pn.Row(gate_cb, pn.HSpacer(), _swatch("gate"), margin=0),
            pn.Row(res_cb, pn.HSpacer(), _swatch("reservoir"), margin=0),
            pn.Row(conn_cb, pn.HSpacer(), _swatch("dashed"), margin=0),
            pn.Row(wq_b_cb, pn.HSpacer(), _swatch("triangle"), margin=0),
            pn.Row(wq_cb, pn.HSpacer(), _swatch("wq"), margin=0),
            pn.Row(out_cb, pn.HSpacer(), _swatch("pin"), margin=0),
        ]
    else:
        layer_rows = [
            pn.Row(chan_cb, pn.HSpacer(), _swatch("line"), margin=0),
            pn.Row(node_cb, pn.HSpacer(), _swatch("circle"), margin=0),
            pn.Row(dir_cb, pn.HSpacer(), _swatch("arrow"), margin=0),
            pn.Row(gate_cb, pn.HSpacer(), _swatch("gate"), margin=0),
            pn.Row(res_cb, pn.HSpacer(), _swatch("reservoir"), margin=0),
            pn.Row(conn_cb, pn.HSpacer(), _swatch("dashed"), margin=0),
            pn.Row(bnd_cb, pn.HSpacer(), _swatch("triangle"), margin=0),
            pn.Row(dicu_cb, pn.HSpacer(), _swatch("dicu"), margin=0),
            pn.Row(other_cb, pn.HSpacer(), _swatch("other"), margin=0),
            pn.Row(out_cb, pn.HSpacer(), _swatch("pin"), margin=0),
        ]
    layers_body = pn.Column(*layer_rows, margin=0)

    def _toggle_layers(_):
        layers_body.visible = not layers_body.visible
        collapse_btn.icon = "chevron-up" if layers_body.visible else "chevron-down"

    collapse_btn.on_click(_toggle_layers)
    layers = pn.Column(
        pn.Row(
            pn.pane.HTML("<b style='letter-spacing:.5px;font-size:15px'>LAYERS</b>", margin=(8, 0, 0, 0)),
            pn.HSpacer(), collapse_btn, margin=0,
        ),
        layers_body, width=_SIDEBAR_W, margin=0, styles=_panel_styles(),
    )

    # --- Tools panel: colour the channels by a CHANNEL property ---------------------------
    color_sel = pn.widgets.Select(options=["None", *_COLOR_BY], value="None", width=_SIDEBAR_W - 34, margin=(0, 0, 6, 0))
    cmap_sel = pn.widgets.Select(options=list(_COLORMAPS), value="Viridis", width=_SIDEBAR_W - 34, margin=(0, 0, 6, 0))
    legend_div = Div(text="")
    color_args = dict(
        r=chan_r, legend=legend_div, base=_CHANNEL_COLOR, prop=color_sel, cmap=cmap_sel,
        keys={label: v[0] for label, v in _COLOR_BY.items()},
        cmaps={label: v[0] for label, v in _COLORMAPS.items()},
        htmls={key: {ck: legend for ck, (_, legend) in by_map.items()} for key, by_map in color_scales.items()},
    )
    color_sel.jscallback(value=_COLOR_BY_JS, args=color_args)
    cmap_sel.jscallback(value=_COLOR_BY_JS, args=color_args)
    tools_collapse = pn.widgets.Button(icon="chevron-up", button_type="light", width=36, height=36, margin=0)
    search_box = pn.Column(margin=0)  # filled in by the Search section below
    tools_body = pn.Column(
        pn.pane.HTML("<div style='font-size:12px;color:#555'>Search</div>", margin=(6, 0, 2, 0)),
        search_box,
        pn.pane.HTML("<div style='font-size:12px;color:#555'>Color channels by</div>", margin=(10, 0, 2, 0)),
        color_sel,
        pn.pane.HTML("<div style='font-size:12px;color:#555'>Color map</div>", margin=(0, 0, 2, 0)),
        cmap_sel, pn.pane.Bokeh(legend_div, margin=0, width=_SIDEBAR_W - 32), margin=0,
    )

    def _toggle_tools(_):
        tools_body.visible = not tools_body.visible
        tools_collapse.icon = "chevron-up" if tools_body.visible else "chevron-down"

    tools_collapse.on_click(_toggle_tools)
    tools = pn.Column(
        pn.Row(
            pn.pane.HTML("<b style='letter-spacing:.5px;font-size:15px'>TOOLS</b>", margin=(8, 0, 0, 0)),
            pn.HSpacer(), tools_collapse, margin=0,
        ),
        tools_body, width=_SIDEBAR_W, margin=0, styles=_panel_styles(),
    )
    sidebar = pn.Column(
        layers, tools, width=_SIDEBAR_W, margin=0,
        styles={
            "background": "white", "height": "100%", "overflow-y": "auto", "flex": "none",
            "border-right": "1px solid #d9dde3", "box-shadow": "2px 0 6px rgba(0,0,0,0.08)", "z-index": "30",
        },
    )

    # --- Zoom / navigation buttons (client-side so they respond instantly) ----------
    zoom_in, zoom_out, home, locate, layers_btn = (
        _icon_button(i) for i in ("plus", "minus", "home", "current-location", "stack-2")
    )
    zoom_in.js_on_click(args=dict(p=p, factor=0.5), code=_ZOOM_JS)
    zoom_out.js_on_click(args=dict(p=p, factor=2.0), code=_ZOOM_JS)
    home.js_on_click(args=dict(p=p), code="p.reset.emit();")
    locate.js_on_click(args=dict(p=p, src=chan_src), code=_ZOOM_SELECTED_JS)
    layers_btn.on_click(lambda _: setattr(layers, "visible", not layers.visible))
    controls = pn.Column(
        zoom_in, zoom_out, home, locate, layers_btn, styles=_card_styles(padding="4px"),
    )
    _overlay(controls, top=16, right=16)

    # --- Coordinate read-out --------------------------------------------------------
    coord_div = Div(text="Lat: --- &nbsp;|&nbsp; Lon: --- &nbsp;|&nbsp; NAD 83")
    p.js_on_event(MouseMove, CustomJS(args=dict(div=coord_div), code=_MOUSE_COORD_JS))

    # --- Search -----------------------------------------------------------------------
    chan_index = {int(n): i for i, n in enumerate(chan_src.data["CHAN_NO"])}
    find_src = ColumnDataSource({"x": [], "y": []})
    p.scatter("x", "y", source=find_src, size=46, fill_color=_SELECT_COLOR, fill_alpha=0.15, line_alpha=0)
    p.scatter("x", "y", source=find_src, size=24, fill_alpha=0, line_color=_SELECT_COLOR, line_width=4)

    compact = [
        ".bk-btn { padding: 2px 8px; font-size: 12px; box-sizing: border-box; }"
        " input.bk-input { height: 28px !important; min-height: 0 !important; padding: 0 6px !important;"
        " font-size: 12px; box-sizing: border-box; }"
    ]
    search_kind = pn.widgets.RadioButtonGroup(
        options=["Channel", "Node"], value="Channel", button_type="light", height=28, margin=0,
        stylesheets=compact,
    )
    search_in = pn.widgets.TextInput(
        name="", placeholder="No.", width=52, height=28, margin=(0, 5), stylesheets=compact,
    )
    search_btn = pn.widgets.Button(
        icon="search", button_type="light", width=30, height=28, margin=0, stylesheets=compact,
    )
    search_msg = pn.pane.HTML("", margin=0, width=_SIDEBAR_W - 32)

    doc = pn.state.curdoc
    searched = {"text": "", "kind": None}

    def _run_search(text, kind):
        find_src.data = {"x": [], "y": []}
        search_msg.object = ""
        chan_src.selected.indices = []  # drop any earlier selection (and its info card)
        if not text:
            return
        num = int(text) if text.isdigit() else None
        reserve = None if any(pp.panel.visible for pp in popups) else 0
        if kind == "Channel" and num in chan_index:
            ci = chan_index[num]
            chan_src.selected.indices = [ci]
            x0, y0, x1, y1 = line_geoms[ci].bounds
            pad = max(x1 - x0, y1 - y0, 1500) * 0.6
            _fit(x0 - pad, x1 + pad, y0 - pad, y1 + pad, reserve)
        elif kind == "Node" and num in node_pos:
            x, y = node_pos[num]
            find_src.data = {"x": [x], "y": [y]}
            _fit(x - 3000, x + 3000, y - 3000, y + 3000, reserve)
        else:
            what = f"{kind} {text}" if num is not None else "a number"
            search_msg.object = (
                f"<div style='color:#b3261e;font-size:12px;padding:6px 2px 0'>"
                f"{'Enter ' + what if num is None else what + ' not found'}</div>"
            )

    def _search(_=None):
        # Editing Bokeh models straight from a widget callback fails without the document lock.
        text, kind = (search_in.value_input or "").strip(), search_kind.value
        searched.update(text=text, kind=kind)
        doc.add_next_tick_callback(lambda: _run_search(text, kind))

    def _clear_search():
        searched.update(text="", kind=None)
        find_src.data = {"x": [], "y": []}
        search_msg.object = ""
        chan_src.selected.indices = []

    def _on_edit(_):
        # Typing or deleting anything (or switching Channel/Node) drops the previous result.
        if searched["text"] and (
            (search_in.value_input or "").strip() != searched["text"] or search_kind.value != searched["kind"]
        ):
            doc.add_next_tick_callback(_clear_search)

    search_in.param.watch(lambda e: _search(), "value")
    search_in.param.watch(_on_edit, "value_input")
    search_kind.param.watch(_on_edit, "value")
    search_btn.on_click(_search)
    search_box[:] = [pn.Row(search_kind, search_in, search_btn, margin=0), search_msg]

    map_area = pn.Column(
        pn.pane.Bokeh(p, sizing_mode="stretch_both", margin=0),
        info_card, controls, popup_panel, bc_panel, src_panel, gate_panel, res_panel, wq_panel,
        _overlay(
            pn.pane.Bokeh(
                coord_div, width=270,
                styles=_card_styles(padding="3px 8px", color="#555", **{"font-size": "11px", "border-radius": "8px"}),
            ),
            bottom=10, left=10,
        ),
        sizing_mode="stretch_width", margin=0,
        styles={"position": "relative", "height": "100%"},
    )
    # The map sits to the right of the sidebar, so nothing of it is drawn beneath Layers or Tools.
    main_row = pn.Row(sidebar, map_area, sizing_mode="stretch_both", margin=0)
    if water_quality:
        variables = ", ".join(sorted({r["kind"] for rows in wq_rows.values() for r in rows})) or "none found"
        what, accent, text = f"Visualizing water quality ({html.escape(variables)})", "#00897b", "#004d40"
    else:
        what, accent, text = "Visualizing hydro", _BLUE, "#0b3d91"
    note = pn.pane.HTML(
        f"<div style='font-size:12px;color:{text};white-space:nowrap'><b>{what}</b>"
        f" from <i>{html.escape(os.path.basename(echo_file))}</i></div>",
        margin=0, styles=_card_styles(padding="6px 12px", **{"border-left": f"4px solid {accent}", "border-radius": "8px"}),
    )
    map_area.append(_overlay(note, top=16, left=16))

    # --- Header ---------------------------------------------------------------------
    map_tab = pn.pane.HTML(
        f"<div style='display:flex;align-items:center;gap:8px;color:{_BLUE};font-weight:600;"
        f"padding:0 18px;height:56px;border-bottom:3px solid {_BLUE};box-sizing:border-box'>"
        f"{_MAP_ICON}<span>Map</span></div>",
        margin=(0, 0, 0, 24),
    )
    header_items = [
        map_tab, pn.HSpacer(),
        pn.widgets.Button(icon="help", button_type="light", width=40, margin=(8, 0)),
        pn.widgets.Button(icon="settings", button_type="light", width=40, margin=(8, 8)),
    ]
    main = [main_row]
    missing = _missing_geometry(echo_file, chans, nodes)
    n_no_dx = int(chans["DX"].isna().sum())

    if scenario_file:
        from dsm2ui.input_compare import build_compare_view

        compare_row = build_compare_view(
            echo_file, scenario_file, channel_geo or _DEFAULT_CHANNEL_GEO, node_geo or _DEFAULT_NODE_GEO
        )
        compare_row.visible = False
        tab_css = [
            ".bk-btn { background: transparent; border: none; border-bottom: 3px solid transparent;"
            " border-radius: 0; height: 56px; padding: 0 18px; font-size: 14px; font-weight: 600;"
            " color: #4b5563; box-shadow: none; }",
            f":host(.tab-active) .bk-btn {{ color: {_BLUE}; border-bottom-color: {_BLUE}; }}",
        ]
        map_btn = pn.widgets.Button(
            name="Map", icon="map", button_type="light", height=56, margin=(0, 0, 0, 24),
            css_classes=["tab-active"], stylesheets=tab_css,
        )
        compare_btn = pn.widgets.Button(
            name="Compare", icon="arrows-diff", button_type="light", height=56, margin=0, stylesheets=tab_css,
        )
        for btn, show_map in ((map_btn, True), (compare_btn, False)):
            btn.js_on_click(
                args=dict(map_row=main_row, compare_row=compare_row, map_btn=map_btn, compare_btn=compare_btn,
                          show_map=show_map),
                code=_TAB_JS,
            )
        header_items[0] = pn.Row(map_btn, compare_btn, margin=0, height=56)
        # One wrapper so the hidden tab leaves no empty card behind it.
        main = [pn.Column(main_row, compare_row, sizing_mode="stretch_both", margin=0)]

    warnings = [
        f"No geometry for {kind[:-1] + 's' * (len(ids) > 1)} {', '.join(map(str, ids))}, not shown on map"
        for kind, ids in missing.items() if ids
    ]
    if _geojson_only_warning(*geo_only):
        warnings.append(_geojson_only_warning(*geo_only))
    if n_no_dx:
        warnings.append(
            f"DX is not available for {n_no_dx} channel{'s' * (n_no_dx > 1)}: the echo file has no DX column and "
            "the deltax scalar is missing, its file was not found, or the file does not list the channel"
        )
    if warnings:
        map_area.append(_overlay(_warning_card(warnings), bottom=40, right=16))

    template = pn.template.FastListTemplate(
        title="DSM2 INPUT VIEWER",
        logo="data:image/svg+xml," + urllib.parse.quote(_LOGO_SVG),
        header=header_items,
        main=main,
        main_layout=None,
        header_background="#ffffff",
        header_color="#1f2937",
        accent_base_color=_BLUE,
        theme_toggle=False,
        collapsed_sidebar=True,
        raw_css=[
            ".main-content, #main, #content, .content { padding: 0 !important; }",
            "#main .card-margin { margin: 0 !important; height: 100% !important; }",
            "#sidebar, #sidebar-button { display: none !important; }",
        ],
    )

    # Each jslink recomputes the document's model graph (~30 links, ~2 s); freeze that until the page is attached.
    attach = template.server_doc

    def server_doc(doc=None, *args, **kwargs):
        doc = doc or pn.state.curdoc
        with doc.models.freeze():
            return attach(doc, *args, **kwargs)

    template.server_doc = server_doc
    return template


@click.command(name="input_viewer")
@click.argument("files", nargs=-1, type=click.Path(dir_okay=False))
@click.option(
    "--input", "echo_file", default=None,
    type=click.Path(dir_okay=False, exists=True, readable=True),
    help="DSM2 hydro echo .inp file containing the CHANNEL table (same as giving one FILE).",
)
@click.option("--compare", type=bool, default=False, help="Optional; giving two FILES or --scenario already compares.")
@click.option(
    "--base", "base_file", default=None,
    type=click.Path(dir_okay=False, exists=True, readable=True),
    help="Base hydro echo .inp file to compare from (same as the first of two FILES).",
)
@click.option(
    "--scenario", "scenario_file", default=None,
    type=click.Path(dir_okay=False, exists=True, readable=True),
    help="Scenario hydro echo .inp file to compare against the base (same as the second of two FILES).",
)
@click.option(
    "--channel", "channel_geo", default=None,
    type=click.Path(dir_okay=False, exists=True, readable=True),
    help="Channel centerline GeoJSON. Defaults to the bundled file.",
)
@click.option(
    "--node", "node_geo", default=None,
    type=click.Path(dir_okay=False, exists=True, readable=True),
    help="Node GeoJSON. Defaults to the bundled file.",
)
@click.option("--port", default=0, show_default=True, type=int, help="Server port (0 = random).")
def input_viewer(files, echo_file, compare, base_file, scenario_file, channel_geo, node_geo, port):
    """Interactive map of DSM2 channels and nodes; click a channel for its properties.

    FILES starts with the kind of echo file: "hydro" or "qual".

    hydro: one hydro echo file to view, or two (base then scenario) to also get a Compare tab, e.g.
    dsm2ui input_viewer hydro hydro_echo.inp

    qual: one qual (or GTM) echo file to view water quality, e.g. dsm2ui input_viewer qual qual_echo.inp. The channels
    come from the tidefile named in the echo file, and its Node Concentration inputs are drawn on the map.
    """
    kind = files[0].lower() if files else ""
    if kind not in ("hydro", "qual"):
        raise click.UsageError(
            "Start with the kind of echo file: dsm2ui input_viewer hydro hydro_echo.inp "
            "or dsm2ui input_viewer qual qual_echo.inp"
        )
    water_quality = kind == "qual"
    files = files[1:]
    missing = [f for f in files if not os.path.isfile(f)]
    if missing:
        raise click.BadParameter(f"File not found: {', '.join(missing)}", param_hint="FILES")
    if water_quality:
        if len(files) + bool(echo_file) != 1 or compare or base_file or scenario_file:
            raise click.UsageError("Give one water quality echo file: dsm2ui input_viewer qual qual_echo.inp")
        echo_file = files[0] if files else echo_file
        files = ()
    if len(files) > 2:
        raise click.UsageError("Give one echo file, or two (base then scenario) to compare.")
    if len(files) == 2:
        base_file, scenario_file = files
    elif files and scenario_file:
        base_file = files[0]
    elif files:
        echo_file = files[0]
    if base_file or scenario_file or compare:
        if not (base_file and scenario_file):
            raise click.UsageError("Comparing needs two echo files: base then scenario.")
        echo_file = base_file
    else:
        if not echo_file:
            raise click.UsageError("Give an echo file: dsm2ui input_viewer hydro A.inp (or two files to compare).")
    pn.extension(
        notifications=True,
        disconnect_notification="Connection to the server was lost (timed out or server stopped). "
        "Relaunch <b>dsm2ui input_viewer</b> if needed, then reload this page.",
    )
    # Parse once up front; each browser session then builds its own widgets from the cache.
    _load_network(echo_file, channel_geo or _DEFAULT_CHANNEL_GEO, node_geo or _DEFAULT_NODE_GEO)
    if scenario_file:
        _load_echo(scenario_file)
    pn.serve(
        lambda: build_input_viewer(echo_file, channel_geo, node_geo, scenario_file, water_quality),
        port=port, title="DSM2 Input Viewer", show=True,
        websocket_max_message_size=200 * 1024 * 1024,  # full-resolution BC series can be tens of MB
        compress_response=True,  # gzip the ~6 MB of BokehJS / Panel scripts; matters over SSH or port forwarding
    )
