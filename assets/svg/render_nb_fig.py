#!/usr/bin/env python3
"""Render a Plotly figure stored in the clustering notebook to a standalone HTML.
Usage: render_nb_fig.py <title_substring> <out.html> [width] [height]
Picks the notebook's plotly figure whose layout.title contains the substring.
Then screenshot the HTML with headless Chrome.
"""
import json, sys
import plotly.graph_objects as go
import plotly.io as pio

NB = "notebooks/candidate_clustering.ipynb"
MIME = "application/vnd.plotly.v1+json"

want = sys.argv[1]
out = sys.argv[2]
w = int(sys.argv[3]) if len(sys.argv) > 3 else 1200
h = int(sys.argv[4]) if len(sys.argv) > 4 else 560

nb = json.load(open(NB))
figdict = None
for c in nb["cells"]:
    if c["cell_type"] != "code":
        continue
    for o in c.get("outputs", []):
        d = o.get("data", {})
        if MIME not in d:
            continue
        lay = d[MIME].get("layout", {})
        t = lay.get("title", {})
        t = t.get("text", "") if isinstance(t, dict) else (t or "")
        if want in t:
            figdict = d[MIME]
if figdict is None:
    sys.exit(f"no plotly figure whose title contains {want!r}")

# headless Chrome has no WebGL -> render scattergl traces as SVG scatter
for tr in figdict.get("data", []):
    if tr.get("type") == "scattergl":
        tr["type"] = "scatter"

fig = go.Figure(figdict)
# de-clutter: drop centroid legend entries, keep markers readable
for tr in fig.data:
    nm = (tr.name or "")
    if "centroid" in nm:
        tr.showlegend = False
    elif tr.mode and "markers" in tr.mode:
        tr.marker.size = 4
        tr.marker.opacity = 0.65
fig.update_layout(
    width=w, height=h,
    paper_bgcolor="white", plot_bgcolor="#f3f4f8",
    margin=dict(l=58, r=120, t=50, b=48),
    font=dict(size=14),
    legend=dict(font=dict(size=11), itemsizing="constant",
                title=dict(text="cluster")),
)
pio.write_html(fig, out, include_plotlyjs=True, full_html=True,
               config={"staticPlot": True})
print(f"wrote {out}")
