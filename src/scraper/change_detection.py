"""Edit/deletion artifact classification.

Canonical implementation. The scraper (`main.py`) imports everything it needs
from here. The API has a legacy copy of similar helpers in `api/main.py`
(`_is_truncation_artifact`, `_is_translation_artifact_api`,
`_classify_change_category`) — reconciling those is tracked separately; they
must ship identical behaviour or artifact counts in the dashboard drift.

Why this exists
---------------
When a tweet's text changes between scrapes, most "changes" we detect are
actually rendering artifacts from X:

- **URL artifact**: X expands/shortens links differently between renders.
- **Translation artifact**: X's auto-translate feature swapped the language
  displayed (Hebrew original → English translation).
- **Truncation artifact**: "Show more" kept the tweet collapsed on one
  scrape and expanded on another.

We silently swallow the first two (baseline update, no record stored). The
heuristics here are tuned empirically on the bot-detection dataset; see
`docs/methodology/change-detection.md` for thresholds rationale.
"""

from __future__ import annotations

import difflib
import re
import unicodedata

__all__ = [
    "classify_change_category",
    "is_capture_artifact",
    "is_truncation_artifact",
    "is_translation_artifact",
    "normalize_for_edit_check",
    "classify_change",
    "diff_text",
    "word_overlap",
]

_ZERO_WIDTH_RE = re.compile(r"[\u200b\u200c\u200d\u2060\ufeff\u00ad]")
_MULTI_WS_RE = re.compile(r"[\s]+")
_URL_RE = re.compile(
    r"https?://\S+|"
    r"pic\.\S+|"
    r"x\.com/\S+|"
    r"\b\w+\.(?:com|org|net|io|co|uk|gov|edu|info|me|tv|be|app|dev|ai|xyz)\b(?:/\S*)?"
)
_URL_PROTO_RE = re.compile(r"https?://")
_URL_QUERY_RE = re.compile(r"\?[^\s]*")
_HASHTAG_MENTION_RE = re.compile(r"[#@]\w+")
_URL_PATH_FRAGMENT_RE = re.compile(
    r"(?:[\w-]+/)+[\w.-]+|"
    r"/[A-Za-z0-9_%-]{4,}(?:\b|$)|"
    r"\?[^\s]*|"
    r"\butm_\w+=[^\s&]*|"
    r"=[A-Za-z0-9_+/=-]{8,}(?:\b|$)|"
    r"\b(?:\w+-){3,}\w+\b|"
    r"\b\w+(?::\w+){2,}(?::\d+)?\b|"
    r"(?=[A-Za-z0-9_~+/=-]*[~+/=])[A-Za-z0-9_~+/=-]{20,}|"
    r"%[0-9A-Fa-f]{2}[\w%.-]*"
)

# Stopwords used by word_overlap(). English + Hebrew coverage because the
# dataset is bilingual. Adding more languages is safe; removing any can
# inflate false positives in artifact detection.
_OVERLAP_STOPWORDS = frozenset(
    (
        "a an the and or but in on of to for is it at by as be was were are "
        "this that with from not no so if do does did has have had he she we they "
        "i me my you your his her its our their will can all been would could "
        "should about up out than them then what when how which who whom where "
        "את של על עם כי גם או אם לא כל יש זה זו אל הוא היא הם הן "
        "אני אנחנו אתה אתם שלי שלו שלה שלהם"
    ).split()
)


# ---------------------------------------------------------------------------
# Normalisation
# ---------------------------------------------------------------------------

def _normalize_text(text: str) -> str:
    """NFC, strip zero-width chars, collapse whitespace, fix mention spacing."""
    t = unicodedata.normalize("NFC", text)
    t = _ZERO_WIDTH_RE.sub("", t)
    t = re.sub(r"\s+(@\w)", r" \1", t)
    t = _MULTI_WS_RE.sub(" ", t)
    return t.strip()


def _rejoin_split_urls(text: str) -> str:
    t = re.sub(r"(https?://)[\s]+", r"\1", text)
    t = re.sub(r"(\.\w{2,6})/[\s]+", r"\1/", t)
    t = re.sub(r"(\w)[\s]+(\.(?:com|org|net|io|co|uk|gov|edu|info|me|tv|be|app|dev|ai|xyz))", r"\1\2", t)
    t = re.sub(r"([~=&+/%-])\s+([A-Za-z0-9])", r"\1\2", t)
    return t


def _normalize_urls_in_text(text: str) -> str:
    t = _rejoin_split_urls(text)
    t = _MULTI_WS_RE.sub(" ", t)
    t = _URL_PROTO_RE.sub("", t)
    t = _URL_QUERY_RE.sub("", t)
    t = t.replace("\u2026", " ").replace("...", " ")
    t = _MULTI_WS_RE.sub(" ", t)
    return t.strip()


def _strip_urls(text: str) -> str:
    t = text.replace("\n", " ").replace("\r", " ")
    t = _rejoin_split_urls(t)
    t = _URL_RE.sub("", t)
    t = _URL_PATH_FRAGMENT_RE.sub("", t)
    return _MULTI_WS_RE.sub(" ", t).strip()


_URL_RESIDUE_RE = re.compile(
    r"\b[0-9a-f]{8,}\b|"
    r"\b\w+\.(?:html|php|asp|aspx|htm|jsp|json|xml)\b|"
    r"\b(?:[0-9a-f]+,)+[0-9a-f]+\b|"
    r"\b[A-Za-z0-9_-]*[0-9][A-Za-z0-9_-]*[0-9][A-Za-z0-9_-]*\b",
    re.IGNORECASE,
)


def _strip_urls_deep(text: str) -> str:
    t = _strip_urls(text)
    t = _URL_RESIDUE_RE.sub("", t)
    return _MULTI_WS_RE.sub(" ", t).strip()


def _strip_ellipsis(text: str) -> str:
    t = text.rstrip()
    for marker in ("\u2026", "...", "\u2026\u200b", "… ", "..."):
        if t.endswith(marker):
            t = t[: -len(marker)].rstrip()
    return t


def normalize_for_edit_check(text: str) -> str:
    """Full normalisation for edit comparison."""
    return _normalize_urls_in_text(_normalize_text(text))


# ---------------------------------------------------------------------------
# Script detection
# ---------------------------------------------------------------------------

def _dominant_script(text: str) -> str:
    counters: dict[str, int] = {}
    for ch in text:
        if not ch.isalpha():
            continue
        cp = ord(ch)
        if 0x0000 <= cp <= 0x024F:
            s = "Latin"
        elif 0x0400 <= cp <= 0x04FF:
            s = "Cyrillic"
        elif 0x0600 <= cp <= 0x06FF or 0xFB50 <= cp <= 0xFDFF or 0xFE70 <= cp <= 0xFEFF:
            s = "Arabic"
        elif 0x0590 <= cp <= 0x05FF or 0xFB1D <= cp <= 0xFB4F:
            s = "Hebrew"
        elif 0x0900 <= cp <= 0x097F:
            s = "Devanagari"
        elif 0x0E00 <= cp <= 0x0E7F:
            s = "Thai"
        elif 0x4E00 <= cp <= 0x9FFF or 0x3400 <= cp <= 0x4DBF:
            s = "CJK"
        elif 0x3040 <= cp <= 0x309F or 0x30A0 <= cp <= 0x30FF:
            s = "Japanese"
        elif 0xAC00 <= cp <= 0xD7AF:
            s = "Korean"
        elif 0x0370 <= cp <= 0x03FF:
            s = "Greek"
        else:
            s = "Other"
        counters[s] = counters.get(s, 0) + 1
    if not counters:
        return "Unknown"
    return max(counters, key=counters.get)  # type: ignore[arg-type]


def _extract_tags_and_body(text: str) -> tuple[set[str], str]:
    tags = set(_HASHTAG_MENTION_RE.findall(text.lower()))
    body = _HASHTAG_MENTION_RE.sub("", text)
    body = _MULTI_WS_RE.sub(" ", body).strip()
    return tags, body


# ---------------------------------------------------------------------------
# Artifact detectors
# ---------------------------------------------------------------------------

def is_truncation_artifact(prev: str, curr: str) -> bool:
    """True iff the difference is pure truncation / URL display / partial capture."""
    p = _normalize_text(prev)
    c = _normalize_text(curr)
    if not p or not c:
        return False
    if c.startswith(p) or p.startswith(c):
        return True

    p_no_ellip = _strip_ellipsis(p)
    c_no_ellip = _strip_ellipsis(c)
    if c.startswith(p_no_ellip) or p.startswith(c_no_ellip):
        return True
    if c_no_ellip.startswith(p_no_ellip) or p_no_ellip.startswith(c_no_ellip):
        return True

    p_url_norm = _normalize_urls_in_text(p)
    c_url_norm = _normalize_urls_in_text(c)
    if p_url_norm and c_url_norm:
        ratio_url = difflib.SequenceMatcher(None, p_url_norm, c_url_norm).ratio()
        if ratio_url > 0.90:
            return True
        if c_url_norm.startswith(p_url_norm) or p_url_norm.startswith(c_url_norm):
            return True

    p_clean = _strip_urls(p)
    c_clean = _strip_urls(c)
    if not p_clean or not c_clean:
        return p_clean == c_clean or (not p_clean and not c_clean)
    p_clean_norm = _MULTI_WS_RE.sub(" ", _strip_ellipsis(p_clean)).strip()
    c_clean_norm = _MULTI_WS_RE.sub(" ", _strip_ellipsis(c_clean)).strip()
    if p_clean_norm == c_clean_norm:
        return True
    if c_clean_norm.startswith(p_clean_norm) or p_clean_norm.startswith(c_clean_norm):
        return True

    ratio_clean = difflib.SequenceMatcher(None, p_clean_norm, c_clean_norm).ratio()
    if ratio_clean > 0.92:
        return True

    p_tags = set(_HASHTAG_MENTION_RE.findall(p.lower()))
    c_tags = set(_HASHTAG_MENTION_RE.findall(c.lower()))
    if p_tags and p_tags == c_tags and ratio_clean > 0.85:
        return True

    shorter, longer = (p_clean_norm, c_clean_norm) if len(p_clean_norm) <= len(c_clean_norm) else (c_clean_norm, p_clean_norm)
    if len(longer) > 1.5 * len(shorter):
        ratio = difflib.SequenceMatcher(None, shorter, longer).ratio()
        if ratio > 0.7:
            return True

    p_deep = _MULTI_WS_RE.sub(" ", _strip_ellipsis(_strip_urls_deep(p))).strip()
    c_deep = _MULTI_WS_RE.sub(" ", _strip_ellipsis(_strip_urls_deep(c))).strip()
    if p_deep and c_deep:
        if p_deep == c_deep:
            return True
        if c_deep.startswith(p_deep) or p_deep.startswith(c_deep):
            return True
        ratio_deep = difflib.SequenceMatcher(None, p_deep, c_deep).ratio()
        if ratio_deep > 0.90:
            return True

    return False


def is_translation_artifact(prev: str, curr: str) -> bool:
    """True iff the two strings look like translations of each other."""
    p = _normalize_text(prev)
    c = _normalize_text(curr)
    if not p or not c:
        return False

    p_tags, p_body = _extract_tags_and_body(p)
    c_tags, c_body = _extract_tags_and_body(c)

    p_body_clean = _strip_urls(p_body)
    c_body_clean = _strip_urls(c_body)
    p_body_clean = _MULTI_WS_RE.sub(" ", _strip_ellipsis(p_body_clean)).strip()
    c_body_clean = _MULTI_WS_RE.sub(" ", _strip_ellipsis(c_body_clean)).strip()
    if not p_body_clean or not c_body_clean:
        return False

    p_words = set(re.findall(r"\w+", p_body_clean.lower()))
    c_words = set(re.findall(r"\w+", c_body_clean.lower()))
    mx = max(len(p_words), len(c_words))
    if mx == 0:
        return False
    body_word_overlap = len(p_words & c_words) / mx

    p_script = _dominant_script(p_body_clean)
    c_script = _dominant_script(c_body_clean)
    if p_script != c_script and p_script != "Unknown" and c_script != "Unknown":
        return body_word_overlap < 0.5

    has_tag_overlap = False
    if p_tags and c_tags:
        tag_ol = len(p_tags & c_tags) / len(p_tags | c_tags)
        has_tag_overlap = tag_ol >= 0.5

    p_entities = set(re.findall(r"\b[A-Z]\w{2,}\b", p_body_clean))
    c_entities = set(re.findall(r"\b[A-Z]\w{2,}\b", c_body_clean))
    shared_entities = p_entities & c_entities

    if len(shared_entities) < 3 and not has_tag_overlap:
        return False

    if body_word_overlap < 0.50:
        ratio = difflib.SequenceMatcher(None, p_body_clean, c_body_clean).ratio()
        return ratio < 0.75
    return False


def is_capture_artifact(prev: str, curr: str) -> bool:
    """True iff the longer text is the shorter one plus trailing tags/mentions.

    This catches the common "scraper captured truncated text on one pass
    and full text on another" scenario: body is identical, only extra
    tokens at the end are #hashtags or @mentions.
    """
    p_clean = _strip_urls(normalize_for_edit_check(prev))
    c_clean = _strip_urls(normalize_for_edit_check(curr))
    if not p_clean or not c_clean:
        return False
    shorter, longer = (p_clean, c_clean) if len(p_clean) <= len(c_clean) else (c_clean, p_clean)
    if not longer.startswith(shorter):
        return False
    extra = longer[len(shorter):].strip()
    if not extra:
        return True
    extra_tokens = set(extra.split())
    return bool(extra_tokens) and all(t.startswith("#") or t.startswith("@") for t in extra_tokens)


def classify_change_category(prev: str | None, curr: str | None) -> str:
    """One of: url_artifact, capture_artifact, translation_artifact, genuine_edit.

    Order matters — truncation checks fire first because they're the
    cheapest and most common artifact; capture checks fire next so
    pure-tag-append cases don't leak into translation detection; and
    genuine edits fall through at the bottom.
    """
    if not prev or not curr:
        return "genuine_edit"
    if is_truncation_artifact(prev, curr):
        return "url_artifact"
    if is_capture_artifact(prev, curr):
        return "capture_artifact"
    if is_translation_artifact(prev, curr):
        return "translation_artifact"
    return "genuine_edit"


# ---------------------------------------------------------------------------
# Edit-distance classification
# ---------------------------------------------------------------------------

def _levenshtein_distance(s1: str, s2: str) -> int:
    if len(s1) < len(s2):
        return _levenshtein_distance(s2, s1)
    if len(s2) == 0:
        return len(s1)
    prev_row = list(range(len(s2) + 1))
    for i, c1 in enumerate(s1):
        curr_row = [i + 1]
        for j, c2 in enumerate(s2):
            cost = 0 if c1 == c2 else 1
            curr_row.append(min(curr_row[j] + 1, prev_row[j + 1] + 1, prev_row[j] + cost))
        prev_row = curr_row
    return prev_row[-1]


def classify_change(prev_text: str | None, curr_text: str | None) -> tuple[int, float, str]:
    """Returns (edit_distance, normalized_distance, classification).

    Classification bands:
        < 0.05 → truncation_artifact
        < 0.15 → minor_edit
        < 0.50 → significant_edit
        else  → major_rewrite
    """
    if not prev_text or not curr_text:
        return (0, 0.0, "significant_edit")
    dist = _levenshtein_distance(prev_text, curr_text)
    max_len = max(len(prev_text), len(curr_text))
    norm = dist / max_len if max_len > 0 else 0.0
    if norm < 0.05:
        cls = "truncation_artifact"
    elif norm < 0.15:
        cls = "minor_edit"
    elif norm < 0.50:
        cls = "significant_edit"
    else:
        cls = "major_rewrite"
    return (dist, round(norm, 4), cls)


def word_overlap(a: str | None, b: str | None) -> float:
    """Content-word overlap after removing stopwords. 0.0–1.0."""
    if not a or not b:
        return 0.0
    wa = set(re.findall(r"\w+", a.lower())) - _OVERLAP_STOPWORDS
    wb = set(re.findall(r"\w+", b.lower())) - _OVERLAP_STOPWORDS
    mx = max(len(wa), len(wb))
    if mx == 0:
        return 0.0
    return len(wa & wb) / mx


def diff_text(before: str, after: str) -> str:
    """Unified diff (no lineterm)."""
    diff = difflib.unified_diff(before.splitlines(), after.splitlines(), lineterm="")
    return "\n".join(diff)
