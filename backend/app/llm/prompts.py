"""Prompts, kept in one place so they can be tuned without touching logic."""

from __future__ import annotations

PARSE_PROMPT = """You are a precise document-conversion engine.
Convert the attached PDF ({page_count} page(s)) into clean GitHub-flavoured Markdown, page by page.

Rules:
- Return JSON only: {{"pages": [{{"page": 1, "markdown": "..."}}, ...]}} with exactly {page_count} entries, numbered 1..{page_count} in document order.
- Preserve all text faithfully. Do not summarise, translate, or invent content.
- Use headings (#, ##, ###) for titles, lists for lists, Markdown tables for tables, and **bold**/*italic* where the source uses emphasis.
- Transcribe text that appears in images or scans (OCR). For figures without text, write a one-line description in italics, e.g. *[Figure: bar chart of revenue by year]*.
- Drop repeated page headers/footers and page numbers.
- If a page is blank, use an empty string for its markdown.
"""

SUMMARY_PROMPT = """Summarise the document below in Markdown.

Format:
- A short title line in bold.
- One or two paragraphs ({target_words} words in total) covering purpose, main content and conclusions.
- A "**Key points**" list with 3-6 bullets.
Write in the same language as the document. Do not invent facts that are not in the text.

<document>
{text}
</document>
"""

PARTIAL_SUMMARY_PROMPT = """The text below is one section of a longer document.
Write a dense Markdown summary of this section (about 150 words) keeping names, numbers and conclusions.
Write in the same language as the text.

<section>
{text}
</section>
"""

COMBINE_PROMPT = """Below are summaries of consecutive sections of one document.
Merge them into a single coherent summary of the whole document.

Format:
- A short title line in bold.
- One or two paragraphs ({target_words} words in total).
- A "**Key points**" list with 3-6 bullets.
Write in the same language as the summaries. Do not invent facts.

<section_summaries>
{text}
</section_summaries>
"""


def summary_prompt(text: str, kind: str, target_words: str) -> str:
    if kind == "partial":
        return PARTIAL_SUMMARY_PROMPT.format(text=text)
    if kind == "combine":
        return COMBINE_PROMPT.format(text=text, target_words=target_words)
    return SUMMARY_PROMPT.format(text=text, target_words=target_words)
