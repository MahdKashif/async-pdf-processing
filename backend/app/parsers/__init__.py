"""Parser registry: adding a parser means adding one entry here."""

from __future__ import annotations

from app.models import ParserName
from app.parsers.base import BaseParser
from app.parsers.llm_parser import LLMParser
from app.parsers.pypdf_parser import PyPDFParser


def get_parser(name: ParserName) -> BaseParser:
    if name == ParserName.PYPDF:
        return PyPDFParser()
    if name == ParserName.GEMINI:
        return LLMParser("gemini")
    if name == ParserName.OPENAI:
        return LLMParser("openai")
    raise ValueError(f"unknown parser: {name}")
