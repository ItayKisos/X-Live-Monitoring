#!/usr/bin/env python3
"""Build Kisos poster: X-Monitoring (SCE Tech Fest) landscape template/header
with ALL of poster-adtm.svg body content re-flowed into it, text kept horizontal.
Each ADTM section is sliced individually and packed into 4 balanced columns,
scaled up to fill the whole landscape body area (no empty space)."""
import base64
import os

# ---- 1. Template <image> (base64) + Students/Advisor cover from poster-sce.svg
sce = open("poster-sce.svg").read().split("\n")
template_image = sce[14]
cover = "\n".join(sce[17:20])

# ---- 2. ADTM defs + body
adtm = open("poster-adtm.svg").read().split("\n")
adtm_defs = "\n".join(adtm[2:4])
body = adtm[14:249]
body = [ln for ln in body if 'fill="#eff0ea"' not in ln]
body_src = "\n".join(body)

# Embed clustering-pca.png as base64 so cairosvg renders it (content unchanged)
if os.path.exists("clustering-pca.png"):
    b64 = base64.b64encode(open("clustering-pca.png", "rb").read()).decode()
    data_uri = f"data:image/png;base64,{b64}"
    body_src = body_src.replace('href="clustering-pca.png"', f'href="{data_uri}"')
    body_src = body_src.replace('xlink:href="clustering-pca.png"', f'xlink:href="{data_uri}"')

# ---- 3. Define each ADTM section as a source window (xmin,xmax,ymin,ymax).
# Left column source x ~ [24,445], right column source x ~ [455,875].
# Tight source windows: left-col content x 28..442, right-col content x 458..882.
SECTIONS = {
    "intro":     (28, 442, 234, 332),    # Introduction & Goal
    "method":    (28, 442, 382, 650),    # Method (5 steps)
    "features":  (28, 442, 666, 828),    # Behavioural Features
    "botdet":    (28, 442, 856, 1030),   # Bot Detection
    "tech":      (28, 442, 1047, 1172),  # Technology Stack
    "collected": (458, 882, 234, 470),   # What We Collected
    "cluster":   (458, 882, 500, 848),   # Behavioral Clustering
    "coord":     (458, 882, 856, 1014),  # Coordinated Activity
    "concl":     (458, 882, 1028, 1148), # Conclusions
}
SRC_W = 424.0  # uniform source-window width


def section(name, tx, ty, scale):
    xmin, xmax, ymin, ymax = SECTIONS[name]
    cid = f"clip_{name}"
    clip = (f'<clipPath id="{cid}">'
            f'<rect x="{xmin}" y="{ymin}" width="{xmax-xmin}" height="{ymax-ymin}"/>'
            f'</clipPath>')
    g = (f'{clip}\n<g transform="translate({tx},{ty}) scale({scale}) '
         f'translate({-xmin},{-ymin})" clip-path="url(#{cid})">\n{body_src}\n</g>')
    return g


def sec_h(name):
    _, _, ymin, ymax = SECTIONS[name]
    return ymax - ymin


# ---- 4. Layout: 3 wide columns. Body area y 120..536 (416 tall), x 6..954.
BODY_TOP = 120.0
BODY_BOT = 536.0
BODY_H = BODY_BOT - BODY_TOP
LEFT = 6.0
RIGHT = 954.0
COL_GAP = 10.0
NCOL = 3
COL_W = (RIGHT - LEFT - COL_GAP * (NCOL - 1)) / NCOL  # ~309

# Assign 9 sections to 3 columns, balancing total source-height per column.
COLS = [
    ["intro", "method", "tech"],          # col1  (98+268+125 = 491)
    ["features", "botdet", "collected"],  # col2  (162+174+236 = 572)
    ["cluster", "coord", "concl"],        # col3  (348+158+120 = 626)
]

GAP_SRC = 22.0  # vertical gap between sections within a column (source units)

# Per-column max scale by height, and overall by width.
scale_w = COL_W / SRC_W
col_scales = []
for col in COLS:
    total_h = sum(sec_h(n) for n in col) + GAP_SRC * (len(col) - 1)
    col_scales.append(BODY_H / total_h)
# Use a single uniform scale = min(width-limit, all height-limits) so text size
# is consistent across the poster and everything fits.
S = min([scale_w] + col_scales)

# Build column groups, vertically centering content in the body area.
groups = []
for ci, col in enumerate(COLS):
    tx = LEFT + ci * (COL_W + COL_GAP)
    total_src_h = sum(sec_h(n) for n in col) + GAP_SRC * (len(col) - 1)
    used_h = total_src_h * S
    # distribute slack as extra gaps so the column fills top->bottom
    slack = BODY_H - used_h
    extra_gap = slack / (len(col) + 1)  # padding above, between, below
    y = BODY_TOP + extra_gap
    for n in col:
        groups.append(section(n, tx, y, S))
        y += sec_h(n) * S + GAP_SRC * S + extra_gap

body_groups = "\n".join(groups)

out = f'''<svg xmlns="http://www.w3.org/2000/svg" xmlns:xlink="http://www.w3.org/1999/xlink" viewBox="0 0 960 540" font-family="ui-sans-serif, system-ui, Segoe UI, Roboto, Helvetica, Arial, sans-serif">
<defs>
{adtm_defs}
</defs>

<!-- ===== X-Monitoring (SCE Tech Fest) template header ===== -->
{template_image}

<!-- Cover baked-in screen-number label, reprint Students/Advisor -->
{cover}

<!-- Cover the template's baked-in section labels + underlines under the header -->
<rect x="0" y="118" width="960" height="26" fill="#ffffff"/>
<!-- Cover baked-in 'Contributions:' / 'Results:' labels lower in the template -->
<rect x="6" y="398" width="220" height="24" fill="#ffffff"/>
<rect x="470" y="396" width="160" height="26" fill="#ffffff"/>

<!-- ===== ADTM content (all 9 sections), horizontal text, packed to fill ===== -->
{body_groups}
</svg>
'''
open("kisos.svg", "w").write(out)
print(f"wrote kisos.svg  scale={S:.3f}  col_scales={[round(c,3) for c in col_scales]}  scale_w={scale_w:.3f}")
