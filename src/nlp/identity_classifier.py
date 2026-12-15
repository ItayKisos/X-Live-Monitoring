"""
Identity classifier for chameleon detection.

Combines keyword-based role classification with sentence-transformer
embeddings to measure semantic distance between profile bio snapshots.

Non-English bios (Hebrew, Arabic) are translated to English before
role classification and similarity comparison.  The originals are
always preserved for display.
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from typing import Any

import numpy as np

logger = logging.getLogger(__name__)

_NON_LATIN_RE = re.compile(r"[\u0590-\u05FF\u0600-\u06FF\uFB50-\uFDFF\uFE70-\uFEFF]")


def _translate_to_english(text: str) -> str:
    """Translate a non-English string to English via googletrans.

    Returns the translated text, or the original if translation fails.
    """
    try:
        from googletrans import Translator

        loop = asyncio.new_event_loop()
        try:
            async def _do():
                async with Translator(service_urls=["translate.googleapis.com"]) as t:
                    result = await t.translate(text, dest="en")
                    return result.text if result and result.text else text
            return loop.run_until_complete(_do())
        finally:
            loop.close()
    except Exception as exc:
        logger.warning("Bio translation failed: %s", exc)
        return text


def translate_bio(bio: str, cache: dict[str, str] | None = None) -> str:
    """Return the English version of a bio.

    If the bio is already Latin-script, returns it unchanged.
    Non-Latin bios (Hebrew, Arabic, etc.) are translated to English.
    An optional *cache* dict avoids repeat API calls for the same text.
    """
    stripped = bio.strip()
    if not stripped:
        return bio
    if not _NON_LATIN_RE.search(stripped):
        return bio
    if cache is not None and stripped in cache:
        return cache[stripped]

    translated = _translate_to_english(stripped)
    time.sleep(0.1)

    if cache is not None:
        cache[stripped] = translated
    return translated


ROLE_KEYWORDS: dict[str, list[str]] = {
    "politician": [
        "politician", "politics", "political", "government", "minister",
        "senator", "congress", "parliament", "knesset", "mk", "mayor",
        "governor", "campaign", "party leader", "elected", "lawmaker",
        "public servant", "diplomat", "ambassador", "councillor",
        "politi", "coalition", "opposition",
    ],
    "doctor_medical": [
        "doctor", "physician", "surgeon", "medical", "medicine", "md",
        "hospital", "clinic", "healthcare", "health care", "nurse",
        "pharmacist", "dentist", "psychiatrist", "psychologist",
        "therapist", "paramedic", "cardiologist", "neurologist",
        "oncologist", "pediatrician", "dermatologist", "patient care",
    ],
    "journalist_media": [
        "journalist", "reporter", "correspondent", "editor", "anchor",
        "columnist", "news", "press", "media", "broadcaster", "podcast",
        "tv host", "radio host", "newsroom", "investigative",
        "photojournalist", "commentator", "freelance writer",
    ],
    "business_finance": [
        "ceo", "cfo", "coo", "cto", "founder", "co-founder", "cofounder",
        "entrepreneur", "business", "investor", "venture", "startup",
        "finance", "financial", "economist", "banking", "trader",
        "analyst", "consultant", "advisor", "hedge fund", "private equity",
        "managing director", "executive", "board member",
    ],
    "tech_engineer": [
        "developer", "engineer", "programmer", "software", "coding",
        "tech", "technology", "data scientist", "machine learning",
        "artificial intelligence", "ai ", "ml ", "devops", "full stack",
        "frontend", "backend", "web developer", "app developer",
        "cybersecurity", "infosec", "blockchain", "crypto developer",
        "saas", "cloud architect",
    ],
    "fitness_sports": [
        "fitness", "yoga", "trainer", "coach", "athlete", "sports",
        "marathon", "gym", "workout", "crossfit", "pilates",
        "nutritionist", "personal trainer", "wellness", "bodybuilding",
        "running", "cycling", "swimming", "football", "basketball",
        "soccer", "boxing", "martial arts", "karate",
    ],
    "legal": [
        "lawyer", "attorney", "advocate", "legal", "law firm",
        "barrister", "solicitor", "judge", "court", "litigation",
        "patent", "intellectual property", "counsel", "paralegal",
        "law professor", "juris", "esquire",
    ],
    "academic_researcher": [
        "professor", "researcher", "academic", "phd", "doctoral",
        "university", "faculty", "lecturer", "scholar", "postdoc",
        "research fellow", "lab director", "dean", "provost",
        "peer review", "published author", "thesis",
    ],
    "artist_creative": [
        "artist", "designer", "creative", "illustrator", "painter",
        "sculptor", "photographer", "filmmaker", "director", "actor",
        "actress", "musician", "singer", "composer", "writer", "author",
        "poet", "choreographer", "graphic designer", "ux designer",
        "ui designer", "art director",
    ],
    "activist_advocacy": [
        "activist", "advocate", "advocacy", "ngo", "nonprofit",
        "human rights", "social justice", "environmental", "climate",
        "charity", "volunteer", "community organizer", "protest",
        "campaign", "grassroots", "humanitarian",
    ],
    "religious_spiritual": [
        "rabbi", "pastor", "priest", "imam", "reverend", "bishop",
        "minister", "church", "mosque", "synagogue", "temple",
        "spiritual", "faith", "chaplain", "evangelical", "orthodox",
        "theology", "seminary",
    ],
    "military_defense": [
        "military", "army", "navy", "air force", "marines", "idf",
        "defense", "defence", "veteran", "soldier", "officer",
        "general", "colonel", "captain", "sergeant", "intelligence",
        "special forces", "combat", "security", "reserve",
    ],
    "celebrity_influencer": [
        "influencer", "content creator", "youtuber", "tiktoker",
        "streamer", "celebrity", "public figure", "model",
        "brand ambassador", "social media", "vlogger", "blogger",
    ],
    "real_estate": [
        "real estate", "realtor", "property", "broker", "housing",
        "commercial real estate", "mortgage", "home sales",
        "property management", "landlord", "construction",
    ],
    "student": [
        "student", "intern", "undergraduate", "graduate student",
        "studying", "college", "high school", "mba", "aspiring",
        "class of", "freshman", "sophomore",
    ],
}

_model = None


def _get_model():
    """Lazy-load the sentence transformer model."""
    global _model
    if _model is None:
        try:
            from sentence_transformers import SentenceTransformer
            logger.info("Loading sentence-transformers model (all-MiniLM-L6-v2)...")
            _model = SentenceTransformer("all-MiniLM-L6-v2")
            logger.info("Model loaded successfully.")
        except ImportError:
            logger.error("sentence-transformers not installed. Run: pip install sentence-transformers")
            raise
    return _model


def classify_role(bio: str | None) -> tuple[str, float]:
    """Classify a bio into one of the predefined role categories.

    Returns (category, confidence) where confidence is
    match_count / total_keywords_in_category.
    """
    if not bio or not bio.strip():
        return ("unclassified", 0.0)

    bio_lower = bio.lower()
    best_cat = "unclassified"
    best_score = 0.0

    for category, keywords in ROLE_KEYWORDS.items():
        matches = sum(1 for kw in keywords if kw in bio_lower)
        if matches > 0:
            score = matches / len(keywords)
            if score > best_score:
                best_score = score
                best_cat = category

    return (best_cat, round(best_score, 4))


def compute_similarity(bio_a: str | None, bio_b: str | None) -> float:
    """Compute cosine similarity between two bios using sentence embeddings.

    Returns a float in [0, 1] where 1 = identical meaning, 0 = unrelated.
    """
    if not bio_a or not bio_b:
        return 0.0
    if not bio_a.strip() or not bio_b.strip():
        return 0.0
    if bio_a.strip() == bio_b.strip():
        return 1.0

    model = _get_model()
    embeddings = model.encode([bio_a, bio_b], normalize_embeddings=True)
    similarity = float(np.dot(embeddings[0], embeddings[1]))
    return max(0.0, min(1.0, similarity))


def analyze_transition(old_bio: str | None, new_bio: str | None) -> dict[str, Any]:
    """Full analysis of a bio transition between two snapshots."""
    old_role, old_conf = classify_role(old_bio)
    new_role, new_conf = classify_role(new_bio)
    similarity = compute_similarity(old_bio, new_bio)
    distance = round(1.0 - similarity, 4)
    role_changed = old_role != new_role
    is_significant = distance > 0.5
    is_dramatic = distance > 0.7

    return {
        "old_role": old_role,
        "old_role_confidence": old_conf,
        "new_role": new_role,
        "new_role_confidence": new_conf,
        "similarity": round(similarity, 4),
        "distance": distance,
        "role_changed": role_changed,
        "is_significant": is_significant,
        "is_dramatic": is_dramatic,
    }


def compute_chameleon_score(
    bio_distance: float,
    role_changed: bool,
    name_changed: bool,
    location_changed: bool,
    website_changed: bool,
    image_changed: bool,
    banner_changed: bool,
) -> float:
    """Compute a composite chameleon score (0-100) from individual signals."""
    score = 0.0

    if bio_distance > 0.5:
        score += 40.0 * min(bio_distance, 1.0)
    elif bio_distance > 0.3:
        score += 20.0 * bio_distance

    if role_changed:
        score += 25.0
    if name_changed:
        score += 15.0
    if location_changed:
        score += 5.0
    if website_changed:
        score += 5.0
    if image_changed:
        score += 10.0
    if banner_changed:
        score += 5.0

    return min(100.0, round(score, 2))


def severity_tier(score: float) -> str:
    if score >= 75:
        return "critical"
    if score >= 50:
        return "high"
    if score >= 25:
        return "moderate"
    return "low"
