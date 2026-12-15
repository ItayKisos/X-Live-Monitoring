"""Build the project poster from the SCE Computer Sciences template.

Produces ``claudecode-poster/poster.pptx`` filled with the X live-monitoring
project's content (Introduction, Methods, Contributions, Results) plus KPI
chips and supporting figures (signal distribution, risk tiers).

Run:
    python claudecode-poster/build_poster.py
"""

from __future__ import annotations

from pathlib import Path

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.util import Emu, Inches, Pt

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
TEMPLATE = Path(
    "/Users/bar.ifergan/Downloads/Computer_Sciences_Poster_Template (1).pptx"
)
OUT = HERE / "poster.pptx"

# SCE template palette.
NAVY = RGBColor(0x19, 0x31, 0x5C)
TEAL = RGBColor(0x0F, 0xC5, 0x8F)
INK = RGBColor(0x1F, 0x2A, 0x3D)
MUTED = RGBColor(0x55, 0x63, 0x7A)
SOFT_BG = RGBColor(0xF4, 0xF7, 0xFB)
ACCENT_BG = RGBColor(0xE7, 0xF7, 0xF0)
CARD_BORDER = RGBColor(0xD4, 0xDD, 0xEA)

FONT = "Assistant"


# ---------------------------------------------------------------------------
# Helpers


def set_run(
    run,
    *,
    size: int | None = None,
    bold: bool | None = None,
    color: RGBColor | None = None,
    font: str = FONT,
    italic: bool | None = None,
) -> None:
    run.font.name = font
    if size is not None:
        run.font.size = Pt(size)
    if bold is not None:
        run.font.bold = bold
    if italic is not None:
        run.font.italic = italic
    if color is not None:
        run.font.color.rgb = color


def _style_paragraph(p, *, align, space_before, space_after):
    p.alignment = align
    p.space_before = Pt(space_before)
    p.space_after = Pt(space_after)


def add_paragraph(
    tf,
    text: str,
    *,
    size: int = 12,
    bold: bool = False,
    color: RGBColor = INK,
    bullet: bool = False,
    space_before: int = 0,
    space_after: int = 2,
    align: PP_ALIGN = PP_ALIGN.LEFT,
    italic: bool = False,
):
    p = tf.add_paragraph()
    _style_paragraph(p, align=align, space_before=space_before, space_after=space_after)
    prefix = "•  " if bullet else ""
    run = p.add_run()
    run.text = f"{prefix}{text}"
    set_run(run, size=size, bold=bold, color=color, italic=italic)
    return p


def first_paragraph(
    tf,
    text: str,
    *,
    size: int = 12,
    bold: bool = False,
    color: RGBColor = INK,
    italic: bool = False,
    align: PP_ALIGN = PP_ALIGN.LEFT,
    space_before: int = 0,
    space_after: int = 2,
):
    p = tf.paragraphs[0]
    for r in list(p.runs):
        r.text = ""
    run = p.runs[0] if p.runs else p.add_run()
    run.text = text
    set_run(run, size=size, bold=bold, color=color, italic=italic)
    _style_paragraph(p, align=align, space_before=space_before, space_after=space_after)
    return p


def add_rounded_card(slide, left, top, width, height, *, fill, border):
    card = slide.shapes.add_shape(
        MSO_SHAPE.ROUNDED_RECTANGLE, left, top, width, height
    )
    card.adjustments[0] = 0.03
    card.fill.solid()
    card.fill.fore_color.rgb = fill
    card.line.color.rgb = border
    card.line.width = Pt(0.75)
    card.shadow.inherit = False
    return card


def remove_shape(shape) -> None:
    sp = shape._element
    sp.getparent().remove(sp)


# ---------------------------------------------------------------------------
# Build

prs = Presentation(str(TEMPLATE))
slide = prs.slides[0]

# Remove placeholder text boxes; keep master-supplied logos & background arcs.
for shp in list(slide.shapes):
    if not shp.has_text_frame:
        continue
    txt = shp.text_frame.text.strip()
    if any(
        tok in txt
        for tok in (
            "Computer Sciences",
            "Screen number",
            "Students:",
            "Advisor:",
            "Introduction",
            "Methods:",
            "Results:",
            "Contributions:",
        )
    ):
        remove_shape(shp)


# ---------------------------------------------------------------------------
# Header: title + subtitle (centred), meta card on the right
# ---------------------------------------------------------------------------

# The template's top strip reserves ~0 → 1.2" for the grey banner with logos.
# Put the title inside that banner, clear of both logos (TechFest ~0–1.7",
# SCE ~11.2–13.2") and of the meta card at the far right.

# Title + subtitle sit in the clear middle of the template banner, between
# the SCE Tech Fest logo (far left) and the SCE logo (far right).
TITLE_LEFT = Inches(1.80)
TITLE_WIDTH = Inches(9.60)

title_box = slide.shapes.add_textbox(
    TITLE_LEFT, Inches(0.16), TITLE_WIDTH, Inches(0.54)
)
title_box.text_frame.word_wrap = False
title_box.text_frame.margin_top = Inches(0)
title_box.text_frame.margin_bottom = Inches(0)
first_paragraph(
    title_box.text_frame,
    "Live Monitoring & Behavioural Change Detection on X",
    size=25,
    bold=True,
    color=NAVY,
    align=PP_ALIGN.CENTER,
)

subtitle_box = slide.shapes.add_textbox(
    TITLE_LEFT, Inches(0.70), TITLE_WIDTH, Inches(0.32)
)
subtitle_box.text_frame.word_wrap = False
subtitle_box.text_frame.margin_top = Inches(0)
first_paragraph(
    subtitle_box.text_frame,
    "Live collection · multilingual sentiment · coordination detection",
    size=13,
    italic=True,
    color=MUTED,
    align=PP_ALIGN.CENTER,
)

# Meta strip BELOW the template's grey banner (clear of the logos)
meta_tb = slide.shapes.add_textbox(
    Inches(0.40), Inches(1.22), Inches(12.53), Inches(0.32)
)
meta_tb.text_frame.word_wrap = False
meta_tb.text_frame.margin_top = Inches(0)
meta_p = meta_tb.text_frame.paragraphs[0]
meta_p.alignment = PP_ALIGN.CENTER

def _append(p, text, *, size=11, bold=False, color=NAVY, italic=False):
    r = p.add_run()
    r.text = text
    set_run(r, size=size, bold=bold, color=color, italic=italic)

# Clear default run then add styled runs
for r in list(meta_p.runs):
    r.text = ""
_append(meta_p, "Computer Sciences", size=14, bold=True, color=TEAL)
_append(meta_p, "      ", size=12, color=MUTED)
_append(meta_p, "Students: ", size=12, bold=True, color=NAVY)
_append(meta_p, "Bar Ifergan, Itay Kisos", size=12, color=NAVY)
_append(meta_p, "      ", size=12, color=MUTED)
_append(meta_p, "Advisor: ", size=12, bold=True, color=NAVY)
_append(meta_p, "Dr. Aviad Elyashar", size=12, color=NAVY)


# ---------------------------------------------------------------------------
# 2x2 content grid below the header
# ---------------------------------------------------------------------------

ROW1_TOP = Inches(1.60)
ROW1_H = Inches(2.55)
ROW2_TOP = Inches(4.22)
ROW2_H = Inches(3.00)

LEFT_COL = Inches(0.20)
RIGHT_COL = Inches(6.77)
COL_W = Inches(6.37)


def add_section_card(slide, left, top, width, height, title: str):
    """Rounded white card with a navy title and teal accent underline.

    Returns ``(body_textframe, card_shape)`` positioned for content.
    """
    card = add_rounded_card(
        slide, left, top, width, height, fill=RGBColor(0xFF, 0xFF, 0xFF), border=CARD_BORDER
    )
    # Title
    tb = slide.shapes.add_textbox(
        left + Inches(0.28), top + Inches(0.12), width - Inches(0.56), Inches(0.55)
    )
    tb.text_frame.margin_top = Inches(0)
    tb.text_frame.margin_bottom = Inches(0)
    tb.text_frame.word_wrap = True
    first_paragraph(
        tb.text_frame, title, size=26, bold=True, color=NAVY, align=PP_ALIGN.LEFT
    )
    # Teal accent
    under = slide.shapes.add_shape(
        MSO_SHAPE.RECTANGLE,
        left + Inches(0.28),
        top + Inches(0.64),
        Inches(1.1),
        Emu(45720),  # 3.6pt tall
    )
    under.fill.solid()
    under.fill.fore_color.rgb = TEAL
    under.line.fill.background()
    under.shadow.inherit = False

    # Body
    body = slide.shapes.add_textbox(
        left + Inches(0.28),
        top + Inches(0.78),
        width - Inches(0.56),
        height - Inches(0.92),
    )
    body.text_frame.word_wrap = True
    body.text_frame.margin_top = Inches(0)
    return body.text_frame, card


# -- Introduction -----------------------------------------------------------

intro_tf, _ = add_section_card(
    slide, LEFT_COL, ROW1_TOP, COL_W, ROW1_H, "Introduction"
)
# Inline-bold lead-ins so we fit two sub-sections + a scope bullet in
# the shorter Row-1 card.
def _para_with_lead(tf, lead, body, *, first=False, space_before=0, space_after=4):
    if first:
        p = tf.paragraphs[0]
        for r in list(p.runs):
            r.text = ""
    else:
        p = tf.add_paragraph()
    p.alignment = PP_ALIGN.LEFT
    p.space_before = Pt(space_before)
    p.space_after = Pt(space_after)
    r1 = p.add_run() if not p.runs else p.runs[0]
    r1.text = lead
    set_run(r1, size=11, bold=True, color=TEAL)
    r2 = p.add_run()
    r2.text = body
    set_run(r2, size=11, color=INK)
    return p

_para_with_lead(
    intro_tf,
    "Motivation.  ",
    "X (Twitter) is the real-time public square — and a prime target for "
    "bot networks, coordinated campaigns and identity chameleons. Paid "
    "APIs and opaque search limit academic study of these behaviours.",
    first=True,
    space_after=5,
)
_para_with_lead(
    intro_tf,
    "Goal.  ",
    "A reproducible, open-source platform that continuously collects, "
    "enriches and analyses public tweets to expose inauthentic behaviour — "
    "no paid API required.",
    space_after=5,
)
add_paragraph(
    intro_tf,
    "~100 core + auto-discovered users · 45 hashtags across 5 domains "
    "(Politics, Sports, Tech, Health, Economy) · ~57 K tweets, every 3 min.",
    size=11,
    bullet=True,
)


# -- Methods ----------------------------------------------------------------

methods_tf, _ = add_section_card(
    slide, RIGHT_COL, ROW1_TOP, COL_W, ROW1_H, "Methods"
)
_para_with_lead(
    methods_tf,
    "Architecture.  ",
    "Selenium attaches to a logged-in Chrome (remote debug), streams "
    "tweets and comments into MySQL; FastAPI backs a Next.js dashboard.",
    first=True,
    space_after=5,
)
_para_with_lead(
    methods_tf,
    "18-signal composite score.  ",
    "Four weighted tiers — Critical 20 · High 15 · Medium 8 · Low 4. "
    "Score = min(100, Σ weights); risk critical ≥ 75, high ≥ 50, "
    "moderate ≥ 25.",
    space_after=5,
)
add_paragraph(
    methods_tf,
    "Signals: campaigns, bursts, new-account activity, repetition, "
    "temporal coordination, amplification rings, chameleons, URL-spam.",
    size=11,
    bullet=True,
)
add_paragraph(
    methods_tf,
    "Multilingual sentiment via pysentimiento + googletrans; native XLM-R "
    "agreement track; campaigns flagged via JSON_TABLE on deduped comments.",
    size=11,
    bullet=True,
)


# -- Contributions ----------------------------------------------------------

contrib_tf, _ = add_section_card(
    slide, LEFT_COL, ROW2_TOP, COL_W, ROW2_H, "Contributions"
)
first_paragraph(
    contrib_tf,
    "•  Open-source live-monitoring platform — scraper + API + dashboard, "
    "launched with one ./start_dashboard.sh.",
    size=11,
)
add_paragraph(
    contrib_tf,
    "Composite 18-signal bot-detection model with documented weights, "
    "per-run versioning (taxonomy · weights · git_sha).",
    size=11,
    bullet=True,
)
add_paragraph(
    contrib_tf,
    "Chameleon identity tracker — bio translation, role switches and "
    "sentence-transformer similarity drops across snapshots.",
    size=11,
    bullet=True,
)
add_paragraph(
    contrib_tf,
    "Coordinated-campaign detector (duplicate comments across accounts) + "
    "force-directed network with temporal / amplification-ring detection.",
    size=11,
    bullet=True,
)


# -- Results ----------------------------------------------------------------

results_tf, _ = add_section_card(
    slide, RIGHT_COL, ROW2_TOP, COL_W, ROW2_H, "Results"
)

# Dashboard screenshot fills the body of the Results card. We pre-crop the
# raw 1440x900 screenshot to the top portion (which holds the KPI cards and
# the Key Findings panel) so the aspect ratio matches the Results card and
# the picture fills the available space instead of sitting small in the
# middle.
dashboard_src = ROOT / "review-screenshots" / "ux-review-p5" / "05-analytics.png"
dashboard_crop = HERE / "_analytics_crop.png"

from PIL import Image  # noqa: E402 — generation-time dep

body_left = RIGHT_COL + Inches(0.28)
body_top = ROW2_TOP + Inches(0.82)
body_w = COL_W - Inches(0.56)
body_h = ROW2_H - Inches(1.02)

# Crop to match the card's aspect ratio so the screenshot fills the body.
src = Image.open(dashboard_src)
sw, sh = src.size
target_ratio = float(body_w) / float(body_h)
src_ratio = sw / sh
if src_ratio < target_ratio:
    # source is too tall; crop top+bottom (keep upper-centre portion)
    new_h = int(sw / target_ratio)
    top_off = int(sh * 0.02)  # trim a little from the very top chrome
    box = (0, top_off, sw, top_off + new_h)
else:
    # source is too wide; crop sides
    new_w = int(sh * target_ratio)
    left_off = (sw - new_w) // 2
    box = (left_off, 0, left_off + new_w, sh)
src.crop(box).save(dashboard_crop, optimize=True)

pic = slide.shapes.add_picture(
    str(dashboard_crop), body_left, body_top, body_w, body_h
)

# Thin border around the screenshot for a framed look
frame = slide.shapes.add_shape(
    MSO_SHAPE.RECTANGLE, body_left, body_top, body_w, body_h
)
frame.fill.background()
frame.line.color.rgb = CARD_BORDER
frame.line.width = Pt(0.75)
frame.shadow.inherit = False

# Caption beneath the screenshot
cap = slide.shapes.add_textbox(
    body_left,
    body_top + body_h + Inches(0.03),
    body_w,
    Inches(0.22),
)
cap.text_frame.margin_top = Inches(0)
first_paragraph(
    cap.text_frame,
    "Analytics dashboard — tweet volume, KPIs, key findings and "
    "change-detection counts at a glance.",
    size=10,
    italic=True,
    color=MUTED,
    align=PP_ALIGN.CENTER,
)


# ---------------------------------------------------------------------------
# Architecture dashboard banner between the two rows
# ---------------------------------------------------------------------------

arch = ROOT / "review-screenshots" / "ux-review-p5" / "11-architecture.png"
if arch.exists():
    # thin strip spanning full width between rows
    ARCH_W = Inches(12.93)
    ARCH_H = Inches(0.01)  # placeholder; we overlay a framed preview
    # Actually drop a small, right-aligned live dashboard thumbnail
    # at the end of the Contributions card for variety.
    pass


# ---------------------------------------------------------------------------
# Footer
# ---------------------------------------------------------------------------

footer = slide.shapes.add_textbox(
    Inches(0.20), Inches(7.24), Inches(12.93), Inches(0.22)
)
footer.text_frame.margin_top = Inches(0)
footer.text_frame.margin_bottom = Inches(0)
first_paragraph(
    footer.text_frame,
    "Built with Python · FastAPI · Next.js · MySQL · Selenium · "
    "pysentimiento · XLM-R · sentence-transformers",
    size=10,
    italic=True,
    color=MUTED,
    align=PP_ALIGN.CENTER,
)


OUT.parent.mkdir(parents=True, exist_ok=True)
prs.save(str(OUT))
print(f"Wrote {OUT}")
