"""XLM-R multilingual sentiment wrapper.

Thin wrapper around ``cardiffnlp/twitter-xlm-roberta-base-sentiment`` — a
public three-class (negative/neutral/positive) model fine-tuned on
multilingual Twitter data. Runs directly on Hebrew/Arabic/English/etc.
with no translation layer. Pairs with the primary pysentimiento path to
generate the paper's agreement table (Table 4).

Design choices:

* **No translation.** That's the entire point — pysentimiento already
  covers the translated path. We want the head-to-head "native"
  comparison.
* **Lazy load.** Importing ``transformers`` + ``torch`` is expensive; we
  defer the load until the first call. Callers typically instantiate
  once and batch.
* **Three-class output** mirrors the primary pipeline so downstream
  reports can line rows up without remapping.
* **Compound score convention.** ``positive - negative``, same as
  ``src/nlp/sentiment.py``. Range [-1, 1].

Inspect the resolved model version via ``XLMRSentiment.model_version``
so the rescoring script can persist it to
``tweet_sentiment_alt_<suffix>.model_version``.
"""

from __future__ import annotations

import logging
import re
from typing import Any

logger = logging.getLogger(__name__)

_MODEL_NAME = "cardiffnlp/twitter-xlm-roberta-base-sentiment"
_LABEL_MAP = {
    "negative": "negative",
    "neutral": "neutral",
    "positive": "positive",
    "NEG": "negative",
    "NEU": "neutral",
    "POS": "positive",
    "LABEL_0": "negative",
    "LABEL_1": "neutral",
    "LABEL_2": "positive",
}


def _clean_tweet(text: str) -> str:
    """Light preprocessing matching CardiffNLP's training conventions."""
    if not text:
        return ""
    text = re.sub(r"https?://\S+", "http", text)
    text = re.sub(r"@\w+", "@user", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text


class XLMRSentiment:
    """Lazy, batched XLM-R sentiment scorer."""

    def __init__(self, device: str | None = None) -> None:
        self._pipe = None
        self._requested_device = device
        self._model_name = _MODEL_NAME
        self._model_version: str | None = None

    @property
    def model_name(self) -> str:
        return self._model_name

    @property
    def model_version(self) -> str:
        """HF model revision (commit hash when available; ``unknown`` otherwise)."""
        return self._model_version or "unknown"

    def _ensure_loaded(self) -> None:
        if self._pipe is not None:
            return
        try:
            from transformers import (  # type: ignore[import-not-found]
                AutoModelForSequenceClassification,
                AutoTokenizer,
                pipeline,
            )
        except ImportError as exc:
            raise RuntimeError(
                "XLMRSentiment requires `transformers` + `torch` — install via requirements.txt."
            ) from exc

        logger.info("Loading XLM-R sentiment model: %s", self._model_name)
        tokenizer = AutoTokenizer.from_pretrained(self._model_name)
        model = AutoModelForSequenceClassification.from_pretrained(self._model_name)
        # Best-effort version capture — some HF cache layouts expose `_commit_hash`.
        self._model_version = getattr(model.config, "_commit_hash", None) or getattr(
            tokenizer, "name_or_path", self._model_name
        )
        device = self._requested_device
        if device is None:
            try:
                import torch  # type: ignore[import-not-found]
                device = "cuda" if torch.cuda.is_available() else "cpu"
            except Exception:
                device = "cpu"
        self._pipe = pipeline(
            task="sentiment-analysis",
            model=model,
            tokenizer=tokenizer,
            device=-1 if device == "cpu" else 0,
            top_k=None,  # return all three class probs
            truncation=True,
            max_length=128,
        )

    def score_one(self, text: str) -> dict[str, Any]:
        """Score a single tweet. Returns dict matching the alt-table schema.

        Keys: ``label``, ``compound_score``, ``model_used``, ``model_version``.
        Neutral (all zeros) is returned for empty input without touching the model.
        """
        cleaned = _clean_tweet(text)
        if not cleaned:
            return {
                "label": "neutral",
                "compound_score": 0.0,
                "model_used": self._model_name,
                "model_version": self.model_version,
            }
        self._ensure_loaded()
        assert self._pipe is not None
        raw = self._pipe(cleaned)
        return self._normalise(raw)

    def score_batch(self, texts: list[str], batch_size: int = 32) -> list[dict[str, Any]]:
        """Score a list of tweets. Empty/short strings are short-circuited."""
        out: list[dict[str, Any]] = []
        pending_idx: list[int] = []
        pending_text: list[str] = []
        for i, t in enumerate(texts):
            cleaned = _clean_tweet(t)
            if not cleaned:
                out.append({
                    "label": "neutral",
                    "compound_score": 0.0,
                    "model_used": self._model_name,
                    "model_version": self.model_version,
                })
            else:
                out.append({})  # placeholder; overwritten below
                pending_idx.append(i)
                pending_text.append(cleaned)

        if not pending_text:
            return out

        self._ensure_loaded()
        assert self._pipe is not None
        raw_results = self._pipe(pending_text, batch_size=batch_size)
        for idx, raw in zip(pending_idx, raw_results):
            out[idx] = self._normalise(raw)
        return out

    def _normalise(self, raw: Any) -> dict[str, Any]:
        # ``pipeline(..., top_k=None)`` returns a list of dicts per input
        # (``[{label, score}, ...]``). When a single string is passed, the
        # outer list wraps one inner list.
        if isinstance(raw, list) and raw and isinstance(raw[0], list):
            raw = raw[0]
        probs = {"negative": 0.0, "neutral": 0.0, "positive": 0.0}
        if isinstance(raw, list):
            for entry in raw:
                lbl = _LABEL_MAP.get(str(entry.get("label", "")).strip(), "")
                if lbl in probs:
                    probs[lbl] = float(entry.get("score", 0.0))
        elif isinstance(raw, dict):
            lbl = _LABEL_MAP.get(str(raw.get("label", "")).strip(), "")
            if lbl in probs:
                probs[lbl] = float(raw.get("score", 0.0))
        label = max(probs.items(), key=lambda kv: kv[1])[0]
        compound = probs["positive"] - probs["negative"]
        return {
            "label": label,
            "compound_score": round(compound, 4),
            "positive": round(probs["positive"], 4),
            "negative": round(probs["negative"], 4),
            "neutral": round(probs["neutral"], 4),
            "model_used": self._model_name,
            "model_version": self.model_version,
        }
