# Project SVG Diagrams

Static, print-ready vector diagrams for the X (Twitter) Live Monitoring System.
All files are standalone, dark-themed, minimal-text SVGs with a `viewBox` so they
scale cleanly. They are built for a **printed poster**: icon-driven, few words,
**no animation and no interactivity**.

Every icon is a hand-built stroke (line) vector — no emoji — so it renders
identically across print, PDF, and browser pipelines.

| File | Diagram |
|------|---------|
| `01-system-architecture.svg` | 5-layer pipeline (Chrome → Scraper → MySQL → FastAPI → Dashboard) with line icons, ports, and down/up flow arrows |
| `02-tech-stack.svg` | Tech chips grouped by layer (Scrape / Data / API / UI / ML) |
| `03-research-domains.svg` | 5 domain nodes with line icons on spokes around a central "X" hub |
| `04-bot-detection-signals.svg` | Bot-score gauge with a fixed needle + 18 weighted signal dots by tier |
| `05-scraper-cycle.svg` | 180-second loop with directional arrows and icon-only steps |
| `06-coordination-network.svg` | Bot ring pointing at a hub vs. a calm organic node |

## Notes

- Colors follow the dashboard's dark zinc/navy theme; each architecture layer and
  research domain has a consistent accent color.
- Minimal text + line icons so they read at poster scale from a distance.
- No `<style>`, no SMIL `<animate>` — fully static for reliable printing.
- All special glyphs use XML numeric entities for encoding safety.
- To rasterize for print at high DPI:
  `rsvg-convert -w 2400 01-system-architecture.svg -o out.png`,
  or open directly in any browser / place straight into the poster.
