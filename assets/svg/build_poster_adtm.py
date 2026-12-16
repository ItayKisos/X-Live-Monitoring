#!/usr/bin/env python3
"""Build assets/svg/poster-adtm.svg — portrait research poster on the ADTM 2026 template.

Canvas: 900 x 1200 px == 90 x 120 cm (10 px / cm) to match the official
ADTM_2026 poster template (Standard Poster Size 90x120 cm, portrait).

Frame + logos are the official template assets (adtm-frame.jpg, adtm-logo.png,
sce-logo.png) referenced relatively so the SVG stays hand-editable.

Re-run after editing:  python3 assets/svg/build_poster_adtm.py
"""
from pathlib import Path

W, H = 900, 1200

MARGIN = 30
GUTTER = 20
COL_W = (W - 2 * MARGIN - GUTTER) // 2  # 410
LX = MARGIN
RX = MARGIN + COL_W + GUTTER  # 460

INK = "#0f172a"
BODY = "#334155"
MUTE = "#64748b"

parts = []


def add(s):
    parts.append(s)


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def section_header(x, y, w, title, accent):
    add(f'<rect x="{x}" y="{y}" width="7" height="23" rx="2" fill="{accent}"/>')
    add(f'<text x="{x+15}" y="{y+18}" fill="{INK}" font-size="21" '
        f'font-weight="800">{title}</text>')
    add(f'<line x1="{x}" y1="{y+30}" x2="{x+w}" y2="{y+30}" '
        f'stroke="#e2e8f0" stroke-width="1.3"/>')
    return y + 30


def paragraph(x, y, lines, size=12.5, lh=19, fill=BODY, weight="400"):
    add(f'<text x="{x}" y="{y}" fill="{fill}" font-size="{size}" '
        f'font-weight="{weight}">')
    for i, ln in enumerate(lines):
        add(f'<tspan x="{x}" dy="{0 if i == 0 else lh}">{ln}</tspan>')
    add('</text>')
    return y + (len(lines) - 1) * lh


def cube(x, y, w, h, num, title, detail, base, top, side, d=10):
    add(f'<polygon points="{x},{y} {x+d},{y-d} {x+w+d},{y-d} {x+w},{y}" fill="{top}"/>')
    add(f'<polygon points="{x+w},{y} {x+w+d},{y-d} {x+w+d},{y-d+h} {x+w},{y+h}" fill="{side}"/>')
    add(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" fill="{base}"/>')
    bcx, bcy = x + 24, y + h / 2
    add(f'<circle cx="{bcx}" cy="{bcy}" r="13" fill="#ffffff" fill-opacity="0.18"/>')
    add(f'<circle cx="{bcx}" cy="{bcy}" r="13" fill="none" stroke="#ffffff" '
        f'stroke-opacity="0.55" stroke-width="1.2"/>')
    add(f'<text x="{bcx}" y="{bcy+5}" text-anchor="middle" fill="#ffffff" '
        f'font-size="14" font-weight="800">{num}</text>')
    tx = x + 46
    add(f'<text x="{tx}" y="{y+h/2-2}" fill="#ffffff" font-size="14" '
        f'font-weight="800">{title}</text>')
    add(f'<text x="{tx}" y="{y+h/2+13}" fill="#ffffff" fill-opacity="0.88" '
        f'font-size="10">{detail}</text>')


def down_arrow(cx, y0, y1):
    add(f'<line x1="{cx}" y1="{y0}" x2="{cx}" y2="{y1}" stroke="#94a3b8" '
        f'stroke-width="2" marker-end="url(#down)"/>')


def stat_card(x, y, w, h, value, label, accent):
    add(f'<g filter="url(#card)"><rect x="{x}" y="{y}" width="{w}" height="{h}" '
        f'rx="6" fill="#ffffff" stroke="#e2e8f0"/></g>')
    add(f'<text x="{x+w/2}" y="{y+h*0.55}" text-anchor="middle" fill="{accent}" '
        f'font-size="24" font-weight="800">{value}</text>')
    add(f'<text x="{x+w/2}" y="{y+h-9}" text-anchor="middle" fill="{MUTE}" '
        f'font-size="11.5">{label}</text>')


def hbar(x, y, w, label, value, maxv, color, unit=""):
    lab_w = 82
    bx, bw = x + lab_w, w - lab_w
    fill_w = max(3, bw * value / maxv)
    add(f'<text x="{x}" y="{y+11}" fill="{BODY}" font-size="11.5" '
        f'font-weight="700">{label}</text>')
    add(f'<rect x="{bx}" y="{y}" width="{bw}" height="14" rx="3" fill="#eef2f7"/>')
    add(f'<rect x="{bx}" y="{y}" width="{fill_w:.0f}" height="14" rx="3" fill="{color}"/>')
    add(f'<text x="{bx+fill_w-5:.0f}" y="{y+11}" text-anchor="end" fill="#ffffff" '
        f'font-size="9.5" font-weight="700">{unit}</text>')


def line_chart(x, y, w, h, pts, peak_x, title):
    """Small line chart (silhouette vs k). pts = [(x,y)...]."""
    xs = [p[0] for p in pts]
    ys = [p[1] for p in pts]
    xmn, xmx = min(xs), max(xs)
    ymn, ymx = min(ys), max(ys)
    pad = (ymx - ymn) * 0.18
    ymn -= pad
    ymx += pad
    pl, pr = x + 38, x + w - 8
    pt, pb = y + 18, y + h - 16
    sx = lambda v: pl + (pr - pl) * (v - xmn) / (xmx - xmn)
    sy = lambda v: pb - (pb - pt) * (v - ymn) / (ymx - ymn)
    add(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="6" fill="#f8fafc" '
        f'stroke="#e2e8f0"/>')
    add(f'<text x="{x+10}" y="{y+13}" fill="{INK}" font-size="11" '
        f'font-weight="700">{title}</text>')
    # y gridlines + labels
    for gv in [ymn + (ymx - ymn) * f for f in (0.0, 0.5, 1.0)]:
        gy = sy(gv)
        add(f'<line x1="{pl}" y1="{gy:.1f}" x2="{pr}" y2="{gy:.1f}" '
            f'stroke="#e9eef5" stroke-width="1"/>')
        add(f'<text x="{pl-4}" y="{gy+3:.1f}" text-anchor="end" fill="{MUTE}" '
            f'font-size="8">{gv:.2f}</text>')
    # polyline
    poly = " ".join(f"{sx(a):.1f},{sy(b):.1f}" for a, b in pts)
    add(f'<polyline points="{poly}" fill="none" stroke="#7c3aed" stroke-width="2"/>')
    # peak marker + label
    py = dict(pts)[peak_x]
    add(f'<circle cx="{sx(peak_x):.1f}" cy="{sy(py):.1f}" r="4.5" fill="#7c3aed" '
        f'stroke="#fff" stroke-width="1.5"/>')
    add(f'<text x="{sx(peak_x):.1f}" y="{sy(py)-8:.1f}" text-anchor="middle" '
        f'fill="#7c3aed" font-size="9" font-weight="800">k={peak_x}</text>')
    # x ticks
    for xv in (xmn, peak_x, xmx):
        add(f'<text x="{sx(xv):.1f}" y="{pb+12}" text-anchor="middle" fill="{MUTE}" '
            f'font-size="8">{xv}</text>')


def segmented_bar(x, y, w, segs, total):
    """Horizontal segmented bar + 2-col legend. segs=[(label,count,color)]."""
    bh = 24
    bx = x
    for label, count, color in segs:
        sw = w * count / total
        add(f'<rect x="{bx:.1f}" y="{y}" width="{sw:.1f}" height="{bh}" fill="{color}"/>')
        if sw > 16:
            add(f'<text x="{bx+sw/2:.1f}" y="{y+16}" text-anchor="middle" '
                f'fill="#ffffff" font-size="10" font-weight="800">{count}</text>')
        bx += sw
    add(f'<rect x="{x}" y="{y}" width="{w}" height="{bh}" rx="3" fill="none" '
        f'stroke="#ffffff" stroke-width="0"/>')
    # legend, two columns
    ly = y + bh + 16
    for i, (label, count, color) in enumerate(segs):
        col = i % 2
        row = i // 2
        lx = x + col * (w / 2)
        yy = ly + row * 16
        add(f'<rect x="{lx}" y="{yy-9}" width="10" height="10" rx="2" fill="{color}"/>')
        add(f'<text x="{lx+15}" y="{yy}" fill="{BODY}" font-size="11.5">'
            f'{label} <tspan font-weight="700" fill="{INK}">{count}</tspan></text>')
    return ly + ((len(segs) + 1) // 2) * 16


def node(cx, cy, r, fill, stroke="#ffffff", sw=1.5):
    add(f'<circle cx="{cx}" cy="{cy}" r="{r}" fill="{fill}" stroke="{stroke}" '
        f'stroke-width="{sw}"/>')


def edge(x1, y1, x2, y2, color, sw=2.4):
    add(f'<line x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2}" stroke="{color}" '
        f'stroke-width="{sw}"/>')


def tlabel(cx, y, text, fill=BODY, size=8.5, weight="400", anchor="middle"):
    add(f'<text x="{cx}" y="{y}" text-anchor="{anchor}" fill="{fill}" '
        f'font-size="{size}" font-weight="{weight}">{text}</text>')


# ---------------------------------------------------------------------------
# document
# ---------------------------------------------------------------------------
add(f'<svg xmlns="http://www.w3.org/2000/svg" '
    f'xmlns:xlink="http://www.w3.org/1999/xlink" viewBox="0 0 {W} {H}" '
    f'font-family="ui-sans-serif, system-ui, Segoe UI, Roboto, Helvetica, Arial, sans-serif">')
add('<defs>')
add('<filter id="card" x="-8%" y="-8%" width="116%" height="116%">'
    '<feDropShadow dx="0" dy="1.5" stdDeviation="2.2" flood-color="#0f172a" '
    'flood-opacity="0.16"/></filter>')
add('<marker id="down" markerWidth="9" markerHeight="9" refX="4.5" refY="6" '
    'orient="auto"><path d="M0,0 L9,0 L4.5,7 Z" fill="#94a3b8"/></marker>')
add('</defs>')

# ===== template frame =====
add(f'<image href="adtm-frame.jpg" xlink:href="adtm-frame.jpg" x="0" y="0" '
    f'width="{W}" height="{H}" preserveAspectRatio="none"/>')

# ===== header (logos + enlarged title block filling the band) =====
add('<image href="adtm-logo.png" xlink:href="adtm-logo.png" x="8" y="4" '
    'width="210" height="210"/>')
add('<image href="sce-logo.png" xlink:href="sce-logo.png" x="620" y="54" '
    'width="260" height="100"/>')
TCX = 428
add(f'<text x="{TCX}" y="58" text-anchor="middle" fill="{INK}" font-size="24" '
    f'font-weight="800">Unmasking Digital Chameleons</text>')
add(f'<text x="{TCX}" y="82" text-anchor="middle" fill="#1e3a8a" font-size="16" '
    f'font-weight="700"><tspan x="{TCX}" dy="0">Longitudinal Analysis of User Identity Shifts</tspan>'
    f'<tspan x="{TCX}" dy="20">and Platform Moderation on X</tspan></text>')
add(f'<line x1="{TCX-170}" y1="130" x2="{TCX+170}" y2="130" stroke="#94a3b8" '
    f'stroke-width="0.8"/>')
add(f'<text x="{TCX}" y="156" text-anchor="middle" fill="{INK}" font-size="20" '
    f'font-weight="700">Bar Ifergan &#183; Itay Kisos</text>')
add(f'<text x="{TCX}" y="178" text-anchor="middle" fill="{BODY}" font-size="16" '
    f'font-weight="700">Advisor: Dr. Aviad Elyashar</text>')
add(f'<text x="{TCX}" y="198" text-anchor="middle" fill="{MUTE}" font-size="13">'
    f'B.Sc. Computer Science &#183; Shamoon College of Engineering</text>')

# sharp transition: opaque light rectangle covers the bottom of the dark header band
add(f'<rect x="0" y="225" width="{W}" height="55" fill="#eff0ea"/>')

# ===========================================================================
# LEFT COLUMN
# ===========================================================================
y = section_header(LX, 240, COL_W, "Introduction &amp; Goal", "#0ea5e9")
paragraph(LX, y + 24, [
    "Automated accounts on X coordinate to amplify content and",
    "manufacture consensus. Since 2023 the API has been locked",
    "down, so we scrape a live session. We build an auditable system",
    "that detects bots, coordinated activity and identity changes.",
], size=13, lh=19)

# ----- Method: 5-stage process cubes (compact) -----
y = section_header(LX, 382, COL_W, "Method", "#6366f1")
stages = [
    ("1", "Define hashtags", "5 research domains · 48 hashtags",
     "#0f766e", "#2a9d8f", "#0a5249"),
    ("2", "Build crawler", "Chrome + Selenium on a live session",
     "#1d4ed8", "#3b6fe0", "#15389b"),
    ("3", "Follow &amp; collect", "tweets · profiles · replies, every 3 min",
     "#4338ca", "#5b54d6", "#2f2c95"),
    ("4", "Extract features", "73 behavioural features · 18 bot signals",
     "#7e22ce", "#9544d8", "#5c1897"),
    ("5", "Analyze &amp; cluster", "composite score · coordination · K-Means",
     "#be123c", "#d33a5e", "#8a0d2c"),
]
cw, ch, gap = 326, 34, 8
cx = LX + (COL_W - cw) // 2
cy = y + 28
for i, (num, title, detail, base, top, side) in enumerate(stages):
    cube(cx, cy, cw, ch, num, title, detail, base, top, side)
    if i < len(stages) - 1:
        down_arrow(cx + cw / 2, cy + ch + 1, cy + ch + gap - 2)
    cy += ch + gap

# ----- Feature families -----
y = section_header(LX, cy + 22, COL_W, "Behavioural Features", "#0d9488")
add(f'<text x="{LX}" y="{y+20}" fill="{BODY}" font-size="11.5">'
    f'<tspan font-weight="700">73 features</tspan> per account, in 7 families:</text>')
fams = [
    ("Sentiment &amp; emotion", 18, "#7c3aed"),
    ("Lexical / content", 16, "#2563eb"),
    ("Edits &amp; deletions", 12, "#dc2626"),
    ("Identity-change", 10, "#ea580c"),
    ("Network &amp; growth", 7, "#0891b2"),
    ("Activity &amp; volume", 6, "#0d9488"),
    ("Engagement", 4, "#ca8a04"),
]
fend = segmented_bar(LX, y + 30, COL_W, fams, 73)

# ----- Bot detection: framework + results -----
y = section_header(LX, fend + 24, COL_W, "Bot Detection — Who We Flagged", "#dc2626")
add(f'<text x="{LX}" y="{y+19}" fill="{BODY}" font-size="11">'
    f'Composite = min(100, &#931; weights) over '
    f'<tspan font-weight="700">18 signals</tspan> in 4 tiers:</text>')
tiers = [("Tier A", "×20", "1 sig", "#dc2626"), ("Tier B", "×15", "7 sig", "#ea580c"),
         ("Tier C", "×8", "6 sig", "#ca8a04"), ("Tier D", "×4", "4 sig", "#64748b")]
tcw = (COL_W - 3 * 8) / 4
tty = y + 26
for i, (lab, wt, cnt, col) in enumerate(tiers):
    tx = LX + i * (tcw + 8)
    add(f'<rect x="{tx}" y="{tty}" width="{tcw:.1f}" height="36" rx="5" fill="{col}"/>')
    add(f'<text x="{tx+tcw/2:.1f}" y="{tty+12}" text-anchor="middle" fill="#ffffff" '
        f'fill-opacity="0.9" font-size="9" font-weight="700">{lab}</text>')
    add(f'<text x="{tx+tcw/2:.1f}" y="{tty+26}" text-anchor="middle" fill="#ffffff" '
        f'font-size="13" font-weight="800">{wt}</text>')
    add(f'<text x="{tx+tcw/2:.1f}" y="{tty+34}" text-anchor="middle" fill="#ffffff" '
        f'fill-opacity="0.85" font-size="7">{cnt}</text>')
ry = tty + 54
add(f'<text x="{LX}" y="{ry}" fill="{INK}" font-size="11" font-weight="700">'
    f'Flagged <tspan fill="{MUTE}" font-weight="400">(of 3,891 that fired a signal):</tspan></text>')
ry2 = ry + 19
rx = LX
for cnt, lab, col in [("3", "critical", "#dc2626"), ("53", "high", "#ea580c"),
                      ("522", "moderate", "#ca8a04")]:
    add(f'<circle cx="{rx+5}" cy="{ry2-4}" r="5" fill="{col}"/>')
    add(f'<text x="{rx+14}" y="{ry2}" fill="{BODY}" font-size="11.5">'
        f'<tspan font-weight="800" fill="{INK}">{cnt}</tspan> {lab}</text>')
    rx += 30 + len(lab) * 6.5 + len(cnt) * 7.5
add(f'<text x="{LX}" y="{ry2+19}" fill="{BODY}" font-size="10.5">'
    f'<tspan font-weight="700">Top signals:</tspan> follower-ratio · emotion-monotony · engagement-anomaly</text>')
add(f'<text x="{LX}" y="{ry2+35}" fill="{BODY}" font-size="10.5">'
    f'<tspan font-weight="700">Where:</tspan> across all 5 domains · '
    f'<tspan font-weight="700">935</tspan> accounts &lt; 1 yr old · 32 identity changes</text>')
# ----- Tech stack icons (below bot detection, left column) -----
ty = ry2 + 58
section_header(LX, ty, COL_W, "Technology Stack", "#2563eb")
icons = [
    ("Python", "#3776ab",
     '<path d="M8,2 C4,2 4,4.5 4,4.5 L4,7 H8.5 V8 H3 C3,8 0,8.2 0,12 C0,15.8 2.6,15.5 2.6,15.5 H4 V12.5 C4,12.5 3.8,10 6.5,10 H10.5 C10.5,10 13,10.1 13,7.5 V4.5 C13,4.5 13.3,2 8,2 Z M5.5,3.5 A1,1 0 1,1 5.5,5.5 A1,1 0 1,1 5.5,3.5 Z" fill="#3776ab"/>'
     '<path d="M8,16 C12,16 12,13.5 12,13.5 V11 H7.5 V10 H13 C13,10 16,9.8 16,6 C16,2.2 13.4,2.5 13.4,2.5 H12 V5.5 C12,5.5 12.2,8 9.5,8 H5.5 C5.5,8 3,7.9 3,10.5 V13.5 C3,13.5 2.7,16 8,16 Z M10.5,14.5 A1,1 0 1,1 10.5,12.5 A1,1 0 1,1 10.5,14.5 Z" fill="#ffd43b"/>'),
    ("Selenium", "#43b02a",
     '<rect x="2" y="2" width="12" height="12" rx="2" fill="#43b02a"/>'
     '<text x="8" y="11.5" text-anchor="middle" fill="#fff" font-size="9" font-weight="800">Se</text>'),
    ("MySQL", "#4479a1",
     '<ellipse cx="8" cy="4" rx="6" ry="2.5" fill="none" stroke="#4479a1" stroke-width="1.5"/>'
     '<path d="M2,4 V12 C2,13.4 4.7,14.5 8,14.5 C11.3,14.5 14,13.4 14,12 V4" fill="none" stroke="#4479a1" stroke-width="1.5"/>'
     '<ellipse cx="8" cy="8" rx="6" ry="2.5" fill="none" stroke="#4479a1" stroke-width="1"/>'
     '<ellipse cx="8" cy="12" rx="6" ry="2.5" fill="none" stroke="#4479a1" stroke-width="1"/>'),
    ("Docker", "#2496ed",
     '<rect x="0" y="7" width="3.5" height="3" rx="0.5" fill="#2496ed"/>'
     '<rect x="4" y="7" width="3.5" height="3" rx="0.5" fill="#2496ed"/>'
     '<rect x="8" y="7" width="3.5" height="3" rx="0.5" fill="#2496ed"/>'
     '<rect x="4" y="3.5" width="3.5" height="3" rx="0.5" fill="#2496ed"/>'
     '<rect x="8" y="3.5" width="3.5" height="3" rx="0.5" fill="#2496ed"/>'
     '<rect x="8" y="0" width="3.5" height="3" rx="0.5" fill="#2496ed"/>'
     '<path d="M0,11.5 C1,14 4,15 8,15 C13,15 15.5,12 16,10.5" fill="none" stroke="#2496ed" stroke-width="1.2"/>'),
    ("FastAPI", "#009688",
     '<rect x="1" y="1" width="14" height="14" rx="3" fill="#009688"/>'
     '<path d="M9,3 L5,8.5 H8.5 L7,13 L11,7.5 H7.5 Z" fill="#fff"/>'),
    ("Next.js", "#0f172a",
     '<circle cx="8" cy="8" r="7" fill="#0f172a"/>'
     '<text x="8" y="11.5" text-anchor="middle" fill="#fff" font-size="8.5" font-weight="800">N</text>'),
    ("React", "#61dafb",
     '<circle cx="8" cy="8" r="2" fill="#61dafb"/>'
     '<ellipse cx="8" cy="8" rx="7" ry="2.8" fill="none" stroke="#61dafb" stroke-width="0.8"/>'
     '<ellipse cx="8" cy="8" rx="7" ry="2.8" fill="none" stroke="#61dafb" stroke-width="0.8" transform="rotate(60 8 8)"/>'
     '<ellipse cx="8" cy="8" rx="7" ry="2.8" fill="none" stroke="#61dafb" stroke-width="0.8" transform="rotate(-60 8 8)"/>'),
    ("XLM-R", "#be123c",
     '<rect x="1" y="1" width="14" height="14" rx="3" fill="#be123c"/>'
     '<text x="8" y="11" text-anchor="middle" fill="#fff" font-size="7.5" font-weight="800">XLM</text>'),
]
icw = (COL_W - 14) / 4
icy = ty + 44
for i, (name, color, svg) in enumerate(icons):
    col = i % 4
    row = i // 4
    ix = LX + col * (icw + 4) + icw / 2 - 13
    iy = icy + row * 44
    add(f'<g transform="translate({ix},{iy}) scale(1.5)">{svg}</g>')
    add(f'<text x="{ix+12}" y="{iy+32}" text-anchor="middle" fill="{BODY}" '
        f'font-size="8.5" font-weight="700">{name}</text>')

# ===========================================================================
# RIGHT COLUMN
# ===========================================================================
y = section_header(RX, 240, COL_W, "What We Collected", "#0d9488")
sc_w = (COL_W - 2 * 10) / 3
stat_card(RX, y + 12, sc_w, 50, "49.7K", "users discovered", "#0d9488")
stat_card(RX + sc_w + 10, y + 12, sc_w, 50, "110K", "tweets collected", "#0d9488")
stat_card(RX + 2 * (sc_w + 10), y + 12, sc_w, 50, "5 mo", "Jan–Jun 2026", "#0d9488")
add(f'<text x="{RX}" y="{y+82}" fill="{INK}" font-size="12" font-weight="700">'
    f'Hashtag tweets by domain</text>')
domains = [
    ("Technology", 22.9, "#2563eb"), ("Economy", 19.6, "#16a34a"),
    ("Politics", 19.0, "#dc2626"), ("Sports", 17.2, "#d97706"),
    ("Health", 13.9, "#0891b2"), ("Other", 8.0, "#94a3b8"),
]
by = y + 94
for name, val, col in domains:
    hbar(RX, by, COL_W, name, val, 22.9, col, unit=f"{val:.1f}K")
    by += 18

# ----- Behavioral Clustering (PCA scatter + silhouette evidence) -----
y = section_header(RX, 502, COL_W, "Behavioral Clustering", "#7c3aed")
img_y, img_h = y + 10, 148
add(f'<defs><clipPath id="pcaClip"><rect x="{RX}" y="{img_y}" width="{COL_W}" '
    f'height="{img_h}" rx="6"/></clipPath></defs>')
add(f'<rect x="{RX}" y="{img_y}" width="{COL_W}" height="{img_h}" rx="6" '
    f'fill="#f8fafc" stroke="#e2e8f0"/>')
add(f'<image href="clustering-pca.png" xlink:href="clustering-pca.png" '
    f'x="{RX}" y="{img_y}" width="{COL_W}" height="{img_h}" '
    f'preserveAspectRatio="xMidYMid slice" clip-path="url(#pcaClip)"/>')
sil_pts = [(2, .378), (3, .393), (4, .405), (5, .416), (6, .425), (7, .433),
           (8, .441), (9, .449), (10, .455), (11, .464), (12, .467), (13, .473),
           (14, .474), (15, .475), (16, .434), (17, .479), (18, .329), (19, .440),
           (20, .487), (21, .449), (22, .462), (23, .311), (24, .328), (25, .433)]
sil_y = img_y + img_h + 8
line_chart(RX, sil_y, COL_W, 82, sil_pts, 20, "Model selection — silhouette vs k")
cy = sil_y + 82 + 12
add(f'<text x="{RX}" y="{cy}" fill="{BODY}" font-size="12">'
    f'<tspan font-weight="700">13,048</tspan> accounts clustered (K-Means, winsorized, 31 features);</text>')
add(f'<text x="{RX}" y="{cy+17}" fill="{BODY}" font-size="12">'
    f'k=2&#8211;25 tested, silhouette peaks at k=20.</text>')
add(f'<text x="{RX}" y="{cy+34}" fill="{BODY}" font-size="12">'
    f'PC1 = bio-edit rate, URL ratio &amp; post-edit rate &#8212; a tail of</text>')
add(f'<text x="{RX}" y="{cy+51}" fill="{BODY}" font-size="12">'
    f'high-edit, link-sharing accounts separates from the dense core.</text>')

# ----- Coordinated Activity: node-link graph of identified accounts -----
y = section_header(RX, 862, COL_W, "Coordinated Activity", "#ea580c")
add(f'<text x="{RX}" y="{y+18}" fill="{BODY}" font-size="12">'
    f'<tspan x="{RX}" dy="0">Candidates flagged for review (temporal co-posting is volume-biased).</tspan>'
    f'<tspan x="{RX}" dy="16">Two robust signals &#8212; a graph of the identified accounts:</tspan></text>')
gx, gy = RX, y + 40
gw, gh = COL_W, 88
add(f'<g filter="url(#card)"><rect x="{gx}" y="{gy}" width="{gw}" height="{gh}" '
    f'rx="6" fill="#ffffff" stroke="#e2e8f0"/></g>')
add(f'<line x1="{gx+186}" y1="{gy+10}" x2="{gx+186}" y2="{gy+gh-10}" '
    f'stroke="#e2e8f0" stroke-width="1"/>')
# left: two lockstep pairs (vertices + edge)
tlabel(gx + 95, gy + 16, "Lockstep pairs · 100% sync", INK, 9.5, "700")
RED = "#b91c1c"
edge(gx + 45, gy + 30, gx + 110, gy + 30, RED, 3)
node(gx + 45, gy + 30, 7, RED); node(gx + 110, gy + 30, 7, RED)
tlabel(gx + 78, gy + 44, "mitchal011 ⇄ rayviatior", BODY, 8.5, "700")
edge(gx + 45, gy + 60, gx + 110, gy + 60, RED, 3)
node(gx + 45, gy + 60, 7, RED); node(gx + 110, gy + 60, 7, RED)
tlabel(gx + 78, gy + 74, "pbi_fr ⇄ pbi_ps", BODY, 8.5, "700")
# right: verbatim-comment star (4 authors -> 1 comment)
ORG = "#ea580c"
tlabel(gx + 300, gy + 16, "Verbatim comment · 4 accounts", INK, 9.5, "700")
ccx, ccy = gx + 330, gy + 40
auth = [(gx + 240, gy + 24), (gx + 232, gy + 40), (gx + 240, gy + 56), (gx + 280, gy + 64)]
hnames = ["MD59771959", "MashaBleadov", "kaliba26", "zzDiklazz"]
for ax_, ay_ in auth:
    edge(ax_, ay_, ccx - 14, ccy, "#fdba74", 1.6)
for (ax_, ay_), nm in zip(auth, hnames):
    node(ax_, ay_, 5, ORG)
add(f'<rect x="{ccx-14}" y="{ccy-12}" width="34" height="24" rx="4" fill="#fff7ed" '
    f'stroke="{ORG}" stroke-width="1.8"/>')
tlabel(ccx + 3, ccy + 6, "&#8220;&#8221;", ORG, 15, "800")
tlabel(gx + 300, gy + 78, "same 279-char reply, word-for-word", MUTE, 8, "400")

# ----- Conclusions -----
y = section_header(RX, gy + gh + 8, COL_W, "Conclusions", "#0ea5e9")
concl = [
    "Open, auditable pipeline runs live on real multilingual X data.",
    "Composite score flags 56 high-risk accounts (3 critical, 53 high).",
    "Coordination candidates: lockstep pairs + one comment by 4 accounts.",
    "Behavioural clustering isolates a high-edit, link-sharing account tail.",
]
add(f'<g font-size="12.5" fill="{BODY}">')
cy = y + 24
for it in concl:
    add(f'<text x="{RX}" y="{cy}"><tspan fill="#3b82f6" font-weight="800">&#8226; </tspan>{it}</text>')
    cy += 20
add('</g>')

add('</svg>')
out = Path(__file__).with_name("poster-adtm.svg")
out.write_text("\n".join(parts), encoding="utf-8")
print(f"wrote {out} ({out.stat().st_size} bytes)")
