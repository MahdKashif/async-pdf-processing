"""Deterministic local mock of an LLM provider.

Used automatically when no API key is configured (mode "auto"), or forced with
GEMINI_MODE=mock / OPENAI_MODE=mock. It needs no network and exercises the
exact same code paths as the real providers:

  * parse_pdf: extracts text from the PDF chunk and turns it into Markdown with
    heuristics (headings, bullet lists, re-joined paragraphs). Pages with no
    text layer get a clearly-labelled OCR placeholder.
  * summarize: an extractive summary (highest-scoring sentences + key points).
  * latency and failure injection (MOCK_LATENCY_MS, MOCK_FAILURE_RATE,
    MOCK_RATE_LIMIT_RATE) to demonstrate retries, cooldowns and fallbacks.

Replace with the real provider by setting GEMINI_API_KEY / OPENAI_API_KEY.
"""

from __future__ import annotations

import asyncio
import random
import re
from collections import Counter

from app.core.config import Settings
from app.core.errors import LLMOutputError, LLMRateLimitError, LLMRetryableError
from app.llm.base import LLMProvider, SummaryKind
from app.pdf.ops import extract_text_from_bytes

_BULLET = re.compile(r"^\s*(?:[•▪◦●○■□➢►\-–—*]|\(?[a-z0-9]{1,3}[.)])\s+", re.IGNORECASE)
_NUMBERED = re.compile(r"^\s*(\d{1,3})[.)]\s+")
_SENTENCE_SPLIT = re.compile(r"(?<=[.!?])\s+(?=[A-Z0-9\"'(\[])")
_WORD = re.compile(r"[A-Za-zÀ-ÿ]{3,}")
_STOPWORDS = set("""
the and for are but not you all any can had her was one our out day get has him his how man new now old see
two way who boy did its let put say she too use that with have this will your from they know want been good
much some time very when come here just like long make many more only over such take than them well were what
which their there these would about after again could every first other shall should those through where while
also into most page pages section figure table may each between within under using used based upon however
""".split())


def text_to_markdown(text: str) -> str:
    """Heuristic text -> Markdown (good enough to make the mock output realistic)."""
    if not text.strip():
        return ""
    raw_lines = [ln.rstrip() for ln in text.split("\n")]
    blocks: list[str] = []
    paragraph: list[str] = []

    def flush() -> None:
        if paragraph:
            joined = " ".join(paragraph)
            joined = re.sub(r"(\w)- (\w)", r"\1\2", joined)  # re-join hyphenated line breaks
            blocks.append(joined)
            paragraph.clear()

    for i, line in enumerate(raw_lines):
        stripped = line.strip()
        if not stripped:
            flush()
            continue
        if re.fullmatch(r"(?:page\s*)?\d{1,4}(?:\s*(?:/|of)\s*\d{1,4})?", stripped, re.IGNORECASE):
            flush()  # a bare page number / running footer: drop it
            continue
        next_line = raw_lines[i + 1].strip() if i + 1 < len(raw_lines) else ""
        words = stripped.split()
        alpha_words = [w for w in words if w[:1].isalpha()]
        looks_heading = (
            bool(alpha_words) and len(stripped) <= 70 and len(words) <= 10
            and not stripped.endswith((".", ",", ";", ":"))
            and (stripped.isupper() or sum(w[:1].isupper() for w in alpha_words) >= len(alpha_words) * 0.6)
            and not _BULLET.match(stripped) and len(next_line) > len(stripped)
        )
        if looks_heading and not paragraph:
            flush()
            blocks.append(f"## {stripped.title() if stripped.isupper() else stripped}")
        elif _NUMBERED.match(stripped):
            flush()
            blocks.append(_NUMBERED.sub(lambda m: f"{m.group(1)}. ", stripped, count=1))
        elif _BULLET.match(stripped):
            flush()
            blocks.append("- " + _BULLET.sub("", stripped, count=1))
        else:
            paragraph.append(stripped)
            if stripped.endswith((".", "!", "?", ":")) and (not next_line or next_line[:1].isupper()):
                flush()
    flush()

    out: list[str] = []
    for block in blocks:
        is_list = block.startswith("- ") or bool(re.match(r"^\d+\. ", block))
        if out and not (is_list and (out[-1].startswith("- ") or re.match(r"^\d+\. ", out[-1]))):
            out.append("")
        out.append(block)
    return "\n".join(out).strip()


def _summary_sentences(text: str) -> list[str]:
    """Body sentences only: drop page markers, headings, bare page numbers; de-duplicate."""
    paragraphs: list[str] = []
    for block in re.split(r"\n\s*\n", text):
        lines = []
        for line in block.splitlines():
            stripped = line.strip()
            words = stripped.split()
            alpha = [w for w in words if w[:1].isalpha()]
            title_like = (len(words) <= 6 and alpha and not stripped.endswith((".", "!", "?", ",", ";"))
                          and all(w[:1].isupper() for w in alpha))
            if (not stripped or title_like or stripped.startswith(("#", "--- Page", "|", "Form fields:"))
                    or re.fullmatch(r"[\d\s.\-/]+", stripped)):
                continue
            lines.append(re.sub(r"^[-*•]\s+", "", stripped))
        if lines:
            paragraphs.append(" ".join(lines))
    seen: set[str] = set()
    sentences: list[str] = []
    for para in paragraphs:
        para = re.sub(r"[*_`>]", "", para)
        for sentence in _SENTENCE_SPLIT.split(para):
            sentence = re.sub(r"\s+", " ", sentence).strip()
            key = re.sub(r"\W+", "", sentence.lower())
            if 40 <= len(sentence) <= 400 and key not in seen:
                seen.add(key)
                sentences.append(sentence)
    return sentences


def extractive_summary(text: str, target_words: int = 220, key_points: int = 5) -> tuple[str, list[str]]:
    sentences = _summary_sentences(text)
    if not sentences:
        words = re.sub(r"\s+", " ", re.sub(r"--- Page \d+ ---|[#*`>|]", " ", text)).split()
        return (" ".join(words[:target_words]) + ("…" if len(words) > target_words else "")), []

    corpus = " ".join(sentences)
    freq = Counter(w.lower() for w in _WORD.findall(corpus) if w.lower() not in _STOPWORDS)
    if not freq:
        return " ".join(sentences[:3]), []
    top = freq.most_common(1)[0][1]

    def score(idx_sentence: tuple[int, str]) -> float:
        idx, sentence = idx_sentence
        tokens = [w.lower() for w in _WORD.findall(sentence) if w.lower() not in _STOPWORDS]
        if not tokens:
            return 0.0
        position_bonus = 1.25 if idx < max(3, len(sentences) // 10) else 1.0
        return position_bonus * sum(freq[t] / top for t in tokens) / (len(tokens) ** 0.5)

    ranked = sorted(enumerate(sentences), key=score, reverse=True)
    chosen, words = [], 0
    for idx, sentence in ranked:
        if words >= target_words:
            break
        chosen.append((idx, sentence))
        words += len(sentence.split())
    chosen.sort()
    used = {i for i, _ in chosen}
    points = [s for i, s in ranked if i not in used][:key_points]
    if len(points) < 2:  # short document: the body already says everything, don't repeat it
        points = []
    points = [p if len(p) <= 160 else p[:157].rsplit(" ", 1)[0] + "…" for p in points]
    return " ".join(s for _, s in chosen), points


class MockProvider(LLMProvider):
    mode = "mock"

    def __init__(self, name: str, settings: Settings, model_id: str):
        self.name = name
        self.s = settings
        self.model_id = model_id
        self._rng = random.Random(settings.mock_seed)

    async def _simulate_call(self) -> None:
        if self.s.mock_latency_ms > 0:
            jitter = self._rng.uniform(0.6, 1.4)
            await asyncio.sleep(self.s.mock_latency_ms / 1000 * jitter)
        roll = self._rng.random()
        if roll < self.s.mock_rate_limit_rate:
            raise LLMRateLimitError("mock: simulated 429 RESOURCE_EXHAUSTED", provider=self.name, retry_after=2)
        if roll < self.s.mock_rate_limit_rate + self.s.mock_failure_rate:
            raise LLMRetryableError("mock: simulated 503 UNAVAILABLE", provider=self.name)

    async def parse_pdf(self, pdf: bytes, page_count: int) -> list[str]:
        await self._simulate_call()
        texts = await asyncio.to_thread(extract_text_from_bytes, pdf)
        if len(texts) != page_count:
            raise LLMOutputError(f"mock: expected {page_count} pages, chunk has {len(texts)}", provider=self.name)
        # A page without a text layer comes back empty: the mock cannot OCR images.
        # The pipeline marks it "empty" with an explanatory note.
        return [text_to_markdown(text) for text in texts]

    async def summarize(self, text: str, *, kind: SummaryKind = "final") -> str:
        await self._simulate_call()
        if kind == "partial":
            body, _ = extractive_summary(text, target_words=120, key_points=0)
            return body
        low, _, high = self.s.summary_target_words.partition("-")
        try:
            target = (int(low) + int(high or low)) // 2
        except ValueError:
            target = 220
        body, points = extractive_summary(text, target_words=target)
        title = next((ln.lstrip("# ").strip() for ln in text.splitlines()
                      if ln.strip() and not ln.startswith("---") and 3 < len(ln.strip()) < 90), "Document summary")
        parts = [f"**{title}**", "", body]
        if points:
            parts += ["", "**Key points**", *[f"- {p}" for p in points]]
        parts += ["", "_Extractive summary generated by the local mock provider (no API key configured)._"]
        return "\n".join(parts)
