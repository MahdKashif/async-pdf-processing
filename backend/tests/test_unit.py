"""Unit tests: pure functions, validation and PDF operations (no Redis)."""

from __future__ import annotations

import sys

import pytest

from app.api.routes.documents import sanitize_filename
from app.core.errors import LLMOutputError
from app.llm.base import parse_pages_json
from app.llm.mock import extractive_summary, text_to_markdown
from app.llm.summarizer import build_document_text, pack
from app.models import PageResult, PageStatus
from app.parsers.chunking import consecutive_runs, plan_ranges
from app.pdf import ops
from app.pdf.ops import PdfOpError, clean_text
from app.pdf.sandbox import run_sandboxed


# ── text helpers ─────────────────────────────────────────────────────────────
def test_clean_text_normalises_ligatures_controls_and_blank_lines():
    assert clean_text("e\ufb03cient\x00 text\r\n\n\n\nnext  \n") == "efficient text\n\nnext"
    assert clean_text("") == ""


@pytest.mark.parametrize("raw, expected", [
    ("../../etc/passwd", "passwd"),
    ("C:\\Users\\x\\report.pdf", "report.pdf"),
    ("", "document.pdf"),
    ("  ..  ", "document.pdf"),
    ("bad\x00name\n.pdf", "bad_name_.pdf"),
    ("رسالة.pdf", "رسالة.pdf"),
])
def test_sanitize_filename(raw, expected):
    assert sanitize_filename(raw) == expected


def test_sanitize_filename_truncates_but_keeps_extension():
    name = sanitize_filename("a" * 500 + ".pdf")
    assert len(name) <= 200 and name.endswith(".pdf")


# ── structured LLM output validation ─────────────────────────────────────────
def test_parse_pages_json_happy_path_and_fences():
    raw = '```json\n{"pages": [{"page": 1, "markdown": "# A"}, {"page": 2, "markdown": "B"}]}\n```'
    assert parse_pages_json(raw, 2, "t") == ["# A", "B"]


def test_parse_pages_json_accepts_bare_list_and_merges_split_page():
    assert parse_pages_json('["a", "b"]', 2, "t") == ["a", "b"]
    raw = '{"pages": [{"page": 1, "markdown": "x"}, {"page": 1, "markdown": "y"}]}'
    assert parse_pages_json(raw, 1, "t") == ["x\n\ny"]


@pytest.mark.parametrize("raw", [
    "", "not json", '{"nope": []}',
    '{"pages": [{"page": 1, "markdown": "a"}]}',                                   # too few
    '{"pages": [{"page": 1, "markdown": "a"}, {"page": 3, "markdown": "c"}]}',   # wrong numbers
])
def test_parse_pages_json_rejects_misaligned_output(raw):
    with pytest.raises(LLMOutputError):
        parse_pages_json(raw, 2, "t")


# ── chunk planning ───────────────────────────────────────────────────────────
def test_consecutive_runs_and_ranges():
    assert consecutive_runs([5, 1, 2, 3, 7]) == [[1, 2, 3], [5], [7]]
    # pages 1-3 and 5, max 2 per chunk -> [0,2) [2,3) [4,5)
    assert plan_ranges([1, 2, 3, 5], 2) == [(0, 2), (2, 3), (4, 5)]
    assert plan_ranges([], 8) == []


# ── summariser helpers ───────────────────────────────────────────────────────
def test_pack_respects_budget_and_splits_huge_blocks():
    parts = pack(["a" * 30, "b" * 30, "c" * 100], 70)
    assert all(len(p) <= 70 for p in parts)
    assert "".join(parts).count("c") == 100


def test_build_document_text_skips_empty_and_failed_pages():
    pages = [PageResult(page=1, content="hello", status=PageStatus.OK),
             PageResult(page=2, content="", status=PageStatus.EMPTY),
             PageResult(page=3, content="x", status=PageStatus.FAILED),
             PageResult(page=4, content="fallback", status=PageStatus.FALLBACK)]
    assert build_document_text(pages) == ["--- Page 1 ---\nhello", "--- Page 4 ---\nfallback"]


# ── mock provider heuristics ─────────────────────────────────────────────────
def test_text_to_markdown_headings_lists_paragraphs():
    md = text_to_markdown("INTRODUCTION\nThis is a long sentence that goes on\nand continues here.\n"
                          "• first item\n• second item\n1) numbered")
    assert md.startswith("## Introduction")
    assert "This is a long sentence that goes on and continues here." in md
    assert "- first item\n- second item" in md
    assert "1. numbered" in md


def test_extractive_summary_deduplicates_and_skips_headings():
    text = ("--- Page 1 ---\n## Title\nRedis streams deliver each message to one consumer in a group reliably. "
            "Redis streams deliver each message to one consumer in a group reliably.\n\n12\n\n"
            "Consumers acknowledge messages once processing has finished successfully.")
    body, points = extractive_summary(text, target_words=200)
    assert body.count("deliver each message") == 1
    assert "Title" not in body and "--- Page" not in body


# ── PDF operations (sandboxed) ───────────────────────────────────────────────
def _inspect(path, tmp_path, password=None, max_pages=200):
    return run_sandboxed("app.pdf.ops:inspect_and_normalize",
                         {"src": str(path), "dst": str(tmp_path / "out.pdf"), "password": password,
                          "max_pages": max_pages}, timeout_s=30, mem_limit_mb=1024)


def test_inspect_plain_pdf(samples, tmp_path):
    info = _inspect(samples / "01_text_report.pdf", tmp_path)
    assert info["page_count"] == 4 and not info["repaired"] and not info["encrypted"]


def test_inspect_repairs_damaged_xref(samples, tmp_path):
    info = _inspect(samples / "08_damaged_xref.pdf", tmp_path)
    assert info["page_count"] == 4
    assert info["repaired"] or info["warnings"] == []  # pypdf may recover it on its own


@pytest.mark.parametrize("name, password, code", [
    ("06_password_secret.pdf", None, "password_required"),
    ("06_password_secret.pdf", "wrong", "wrong_password"),
    ("09_not_really_a.pdf", None, "not_pdf"),
    ("10_truncated.pdf", None, "pdf_unreadable"),
    ("11_empty.pdf", None, "not_pdf"),
])
def test_inspect_rejections(samples, tmp_path, name, password, code):
    with pytest.raises(PdfOpError) as exc:
        _inspect(samples / name, tmp_path, password)
    assert exc.value.code == code


def test_inspect_decrypts_with_password_and_owner_only(samples, tmp_path):
    info = _inspect(samples / "06_password_secret.pdf", tmp_path, "secret")
    assert info["decrypted"] and info["page_count"] == 4
    info = _inspect(samples / "07_owner_restricted.pdf", tmp_path)
    assert info["decrypted"] and any("restrictions" in w for w in info["warnings"])


def test_inspect_page_limit(samples, tmp_path):
    with pytest.raises(PdfOpError) as exc:
        _inspect(samples / "04_long_60_pages.pdf", tmp_path, max_pages=10)
    assert exc.value.code == "too_many_pages"


def test_analyze_classifies_text_scanned_blank(samples):
    pages = ops.analyze_pages(str(samples / "03_mixed_text_scan_blank.pdf"), 0, 10, 20)
    assert [p["kind"] for p in pages] == ["text", "image_only", "blank", "text"]
    assert pages[0]["char_count"] > 100 and pages[1]["image_count"] == 1


def test_analyze_extracts_form_fields(samples):
    page = ops.analyze_pages(str(samples / "05_filled_form.pdf"), 0, 1, 20)[0]
    assert ["name", "Ada Lovelace"] in page["form_fields"]
    assert "Ada Lovelace" in page["text"]


def test_split_pages_produces_standalone_pdfs(samples):
    blobs = ops.split_pages(str(samples / "04_long_60_pages.pdf"), [(0, 2), (59, 60)])
    assert [len(ops.extract_text_from_bytes(b)) for b in blobs] == [2, 1]


def test_sandbox_timeout_kills_child():
    with pytest.raises(PdfOpError) as exc:
        run_sandboxed("tests.helpers:sleep", {"seconds": 30}, timeout_s=1, mem_limit_mb=0)
    assert exc.value.code == "pdf_too_complex"


def test_sandbox_reports_child_crash():
    with pytest.raises(PdfOpError) as exc:
        run_sandboxed("os:abort", {}, timeout_s=10, mem_limit_mb=0)
    assert exc.value.code == "pdf_too_complex"


@pytest.mark.skipif(sys.platform != "linux", reason="RLIMIT_AS is enforced reliably on Linux only")
def test_sandbox_memory_limit():
    assert run_sandboxed("tests.helpers:allocate", {"megabytes": 10}, timeout_s=30, mem_limit_mb=400) > 0
    with pytest.raises(PdfOpError) as exc:
        run_sandboxed("tests.helpers:allocate", {"megabytes": 2000}, timeout_s=30, mem_limit_mb=400)
    assert exc.value.code == "pdf_too_complex"
