"""
Sentiment, emotion, and hate-speech analysis for scraped tweets.

Uses pysentimiento (transformer-based) for three tasks:
  - Sentiment: positive / negative / neutral
  - Emotion: joy, sadness, anger, surprise, disgust, fear, others
  - Hate speech: hateful, targeted, aggressive

For non-English text, googletrans translates to English before analysis.
Natively supported languages (en, es, it, pt) use pysentimiento directly.
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from typing import Any

logger = logging.getLogger(__name__)

_HEBREW_RE = re.compile(r"[\u0590-\u05FF]")
_LATIN_RE = re.compile(r"[A-Za-z]")

_PYSENTIMIENTO_LANGS = {"en", "es", "it", "pt"}


def _detect_script(text: str) -> str:
    """Fast heuristic: returns 'hebrew', 'latin', or 'other'."""
    hebrew = len(_HEBREW_RE.findall(text))
    latin = len(_LATIN_RE.findall(text))
    if hebrew > latin:
        return "hebrew"
    if latin > 0:
        return "latin"
    return "other"


def _clean_tweet(text: str) -> str:
    """Strip URLs, @mentions, and excessive whitespace for cleaner analysis."""
    text = re.sub(r"https?://\S+", "", text)
    text = re.sub(r"@\w+", "", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text


def _empty_result() -> dict[str, Any]:
    return {
        "compound": 0.0,
        "positive": 0.0,
        "negative": 0.0,
        "neutral": 1.0,
        "label": "neutral",
        "model_used": "pysentimiento",
        "translated_text": None,
        "source_lang": None,
        "joy": 0.0,
        "sadness": 0.0,
        "anger": 0.0,
        "surprise": 0.0,
        "disgust": 0.0,
        "fear": 0.0,
        "others_emotion": 0.0,
        "dominant_emotion": "others",
        "hateful": 0.0,
        "targeted": 0.0,
        "aggressive": 0.0,
        "is_hateful": 0,
    }


class SentimentAnalyzer:
    """Batch-oriented analyzer backed by pysentimiento + googletrans."""

    def __init__(self) -> None:
        from pysentimiento import create_analyzer

        logger.info("Loading pysentimiento models (sentiment, emotion, hate_speech)...")
        self._sentiment = create_analyzer(task="sentiment", lang="en")
        self._emotion = create_analyzer(task="emotion", lang="en")
        self._hate_speech = create_analyzer(task="hate_speech", lang="en")
        self._translator = None
        logger.info("pysentimiento models loaded.")

    def _get_translator(self):
        if self._translator is None:
            from googletrans import Translator
            self._translator = Translator()
        return self._translator

    def _translate_to_english(self, text: str) -> tuple[str, str | None]:
        """Translate text to English. Returns (translated_text, detected_lang) or (original, None) on failure."""
        try:
            translator = self._get_translator()
            loop = asyncio.new_event_loop()
            try:
                result = loop.run_until_complete(self._do_translate(translator, text))
            finally:
                loop.close()
            if result and result.text:
                return result.text, getattr(result, "src", None)
        except Exception as e:
            logger.warning("Translation failed: %s", e)
        return text, None

    async def _do_translate(self, translator, text: str):
        async with type(translator)(service_urls=["translate.googleapis.com"]) as t:
            return await t.translate(text, dest="en")

    def _translate_batch(self, texts: list[str]) -> list[tuple[str, str | None]]:
        """Translate a batch of texts to English with basic rate-limit handling."""
        results: list[tuple[str, str | None]] = []
        for text in texts:
            translated, lang = self._translate_to_english(text)
            results.append((translated, lang))
            time.sleep(0.1)
        return results

    def analyze_one(self, text: str) -> dict[str, Any]:
        """Return full analysis dict for a single piece of text."""
        cleaned = _clean_tweet(text) if text else ""
        if not cleaned:
            return _empty_result()

        result = _empty_result()
        script = _detect_script(cleaned)
        analysis_text = cleaned
        translated_text = None
        source_lang = None

        if script != "latin":
            analysis_text, source_lang = self._translate_to_english(cleaned)
            if source_lang:
                translated_text = analysis_text
                result["translated_text"] = translated_text
                result["source_lang"] = source_lang
                result["model_used"] = f"pysentimiento+googletrans"
            else:
                result["model_used"] = "pysentimiento"
        else:
            result["model_used"] = "pysentimiento"

        try:
            sent_out = self._sentiment.predict(analysis_text)
            probas = sent_out.probas
            pos = probas.get("POS", probas.get("pos", 0.0))
            neg = probas.get("NEG", probas.get("neg", 0.0))
            neu = probas.get("NEU", probas.get("neu", 0.0))
            compound = pos - neg

            label_raw = str(sent_out.output).upper()
            if label_raw == "POS":
                label = "positive"
            elif label_raw == "NEG":
                label = "negative"
            else:
                label = "neutral"

            result["compound"] = round(compound, 4)
            result["positive"] = round(pos, 4)
            result["negative"] = round(neg, 4)
            result["neutral"] = round(neu, 4)
            result["label"] = label
        except Exception as e:
            logger.warning("Sentiment analysis failed: %s", e)

        try:
            emo_out = self._emotion.predict(analysis_text)
            probas = emo_out.probas
            result["joy"] = round(probas.get("joy", 0.0), 4)
            result["sadness"] = round(probas.get("sadness", 0.0), 4)
            result["anger"] = round(probas.get("anger", 0.0), 4)
            result["surprise"] = round(probas.get("surprise", 0.0), 4)
            result["disgust"] = round(probas.get("disgust", 0.0), 4)
            result["fear"] = round(probas.get("fear", 0.0), 4)
            result["others_emotion"] = round(probas.get("others", 0.0), 4)
            result["dominant_emotion"] = str(emo_out.output)
        except Exception as e:
            logger.warning("Emotion analysis failed: %s", e)

        try:
            hate_out = self._hate_speech.predict(analysis_text)
            probas = hate_out.probas
            result["hateful"] = round(probas.get("hateful", 0.0), 4)
            result["targeted"] = round(probas.get("targeted", 0.0), 4)
            result["aggressive"] = round(probas.get("aggressive", 0.0), 4)
            result["is_hateful"] = 1 if probas.get("hateful", 0.0) > 0.5 else 0
        except Exception as e:
            logger.warning("Hate speech analysis failed: %s", e)

        return result

    def analyze_batch(
        self,
        texts: list[str],
        batch_size: int = 500,
    ) -> list[dict[str, Any]]:
        """Analyze a list of texts in chunks."""
        results: list[dict[str, Any]] = []
        for i in range(0, len(texts), batch_size):
            chunk = texts[i : i + batch_size]

            needs_translation = []
            for idx, t in enumerate(chunk):
                cleaned = _clean_tweet(t) if t else ""
                script = _detect_script(cleaned) if cleaned else "other"
                if cleaned and script != "latin":
                    needs_translation.append((idx, cleaned))

            translations: dict[int, tuple[str, str | None]] = {}
            if needs_translation:
                translated = self._translate_batch([t for _, t in needs_translation])
                for (idx, _), (trans_text, lang) in zip(needs_translation, translated):
                    translations[idx] = (trans_text, lang)

            for idx, t in enumerate(chunk):
                cleaned = _clean_tweet(t) if t else ""
                if not cleaned:
                    results.append(_empty_result())
                    continue

                result = _empty_result()
                script = _detect_script(cleaned)

                if idx in translations:
                    analysis_text, source_lang = translations[idx]
                    result["translated_text"] = analysis_text
                    result["source_lang"] = source_lang
                    result["model_used"] = "pysentimiento+googletrans"
                else:
                    analysis_text = cleaned
                    result["model_used"] = "pysentimiento"

                try:
                    sent_out = self._sentiment.predict(analysis_text)
                    probas = sent_out.probas
                    pos = probas.get("POS", probas.get("pos", 0.0))
                    neg = probas.get("NEG", probas.get("neg", 0.0))
                    neu = probas.get("NEU", probas.get("neu", 0.0))
                    result["compound"] = round(pos - neg, 4)
                    result["positive"] = round(pos, 4)
                    result["negative"] = round(neg, 4)
                    result["neutral"] = round(neu, 4)
                    label_raw = str(sent_out.output).upper()
                    if label_raw == "POS":
                        result["label"] = "positive"
                    elif label_raw == "NEG":
                        result["label"] = "negative"
                    else:
                        result["label"] = "neutral"
                except Exception:
                    pass

                try:
                    emo_out = self._emotion.predict(analysis_text)
                    ep = emo_out.probas
                    result["joy"] = round(ep.get("joy", 0.0), 4)
                    result["sadness"] = round(ep.get("sadness", 0.0), 4)
                    result["anger"] = round(ep.get("anger", 0.0), 4)
                    result["surprise"] = round(ep.get("surprise", 0.0), 4)
                    result["disgust"] = round(ep.get("disgust", 0.0), 4)
                    result["fear"] = round(ep.get("fear", 0.0), 4)
                    result["others_emotion"] = round(ep.get("others", 0.0), 4)
                    result["dominant_emotion"] = str(emo_out.output)
                except Exception:
                    pass

                try:
                    hate_out = self._hate_speech.predict(analysis_text)
                    hp = hate_out.probas
                    result["hateful"] = round(hp.get("hateful", 0.0), 4)
                    result["targeted"] = round(hp.get("targeted", 0.0), 4)
                    result["aggressive"] = round(hp.get("aggressive", 0.0), 4)
                    result["is_hateful"] = 1 if hp.get("hateful", 0.0) > 0.5 else 0
                except Exception:
                    pass

                results.append(result)
        return results
