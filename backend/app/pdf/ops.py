"""Low-level PDF operations.

IMPORTANT: these functions are designed to run inside the sandbox child
process (see `sandbox.py`), never directly in the API or worker event loop.
PDF libraries can hang or allocate unbounded memory on hostile or broken files
(decompression bombs, reference cycles, malformed xref tables). Running them in
a killable child with a memory cap means a bad file fails *its own job* and
nothing else.

All functions take/return only plain picklable data.
"""

from __future__ import annotations

import io
import os
import re
import shutil
import unicodedata
from typing import Any

_CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
_MANY_BLANK_LINES = re.compile(r"\n{3,}")
_TRAILING_WS = re.compile(r"[ \t]+\n")


class PdfOpError(Exception):
    """A PDF problem with a stable, user-facing error code."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def clean_text(text: str) -> str:
    """Normalise extracted text: Unicode NFKC (fixes ligatures like 'ﬁ'),
    strip control characters / NULs, tidy whitespace."""
    if not text:
        return ""
    text = unicodedata.normalize("NFKC", text)
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    text = _CONTROL_CHARS.sub("", text)
    text = _TRAILING_WS.sub("\n", text)
    text = _MANY_BLANK_LINES.sub("\n\n", text)
    return text.strip()


def has_pdf_header(path: str) -> bool:
    # The spec allows junk before the header; Acrobat accepts it within the first 1 KB.
    with open(path, "rb") as fh:
        return b"%PDF-" in fh.read(1024)


# ── inspect & normalise ──────────────────────────────────────────────────────
def inspect_and_normalize(src: str, dst: str, password: str | None, max_pages: int) -> dict[str, Any]:
    """Validate a PDF and write a *normalised* copy to `dst`.

    The normalised copy is decrypted (if a password was needed) and repaired (if
    the original was structurally broken), so downstream steps never need the
    password and never see the broken structure. If no changes were needed the
    original is simply copied.
    """
    import pikepdf
    from pypdf import PdfReader

    if not has_pdf_header(src):
        raise PdfOpError("not_pdf", "File does not look like a PDF (missing %PDF header).")

    info: dict[str, Any] = {"repaired": False, "decrypted": False, "encrypted": False, "warnings": []}

    reader = None
    open_error: Exception | None = None
    try:
        reader = PdfReader(src, strict=False)
        if not reader.is_encrypted:
            _ = len(reader.pages)  # forces the page tree to load
    except Exception as exc:  # broken structure -> try repair below
        reader, open_error = None, exc

    if reader is not None and reader.is_encrypted:
        info["encrypted"] = True
        _decrypt_with_pikepdf(src, dst, password, info)
    elif reader is None:
        # pypdf could not open it. qpdf (via pikepdf) repairs many broken files.
        try:
            with pikepdf.open(src) as pdf:
                pdf.save(dst)
            info["repaired"] = True
            info["warnings"].append("The PDF was structurally damaged and has been repaired automatically.")
        except pikepdf.PasswordError:
            info["encrypted"] = True
            _decrypt_with_pikepdf(src, dst, password, info)
        except Exception as exc:
            raise PdfOpError(
                "pdf_unreadable",
                f"The PDF is corrupt and could not be repaired ({type(open_error or exc).__name__}).",
            ) from exc
    else:
        shutil.copyfile(src, dst)

    try:
        final = PdfReader(dst, strict=False)
        page_count = len(final.pages)
    except Exception as exc:
        raise PdfOpError("pdf_unreadable", f"The PDF page tree could not be read ({type(exc).__name__}).") from exc

    if page_count == 0:
        raise PdfOpError("no_pages", "The PDF contains no pages.")
    if page_count > max_pages:
        raise PdfOpError("too_many_pages", f"The PDF has {page_count} pages; the limit is {max_pages}.")

    try:
        attachments = final.attachments
        if attachments:
            info["warnings"].append(
                f"The PDF contains {len(attachments)} embedded attachment(s); only the main document is processed."
            )
    except Exception:
        pass

    info["page_count"] = page_count
    info["pdf_version"] = (final.pdf_header or "").replace("%PDF-", "")
    info["size_bytes"] = os.path.getsize(dst)
    return info


def _decrypt_with_pikepdf(src: str, dst: str, password: str | None, info: dict[str, Any]) -> None:
    import pikepdf

    # Owner-password-only PDFs open with an empty user password: no prompt needed.
    for candidate in ("", password) if password else ("",):
        try:
            with pikepdf.open(src, password=candidate) as pdf:
                pdf.save(dst)  # saving without encryption= writes a decrypted copy
            info["decrypted"] = True
            if candidate == "":
                info["warnings"].append("The PDF had usage restrictions; they were removed for text extraction.")
            return
        except pikepdf.PasswordError:
            continue
        except Exception as exc:
            raise PdfOpError("pdf_unreadable", f"Encrypted PDF could not be opened ({type(exc).__name__}).") from exc

    if password:
        raise PdfOpError("wrong_password", "The supplied password is incorrect for this PDF.")
    raise PdfOpError("password_required", "This PDF is password-protected. Upload it again with its password.")


# ── per-page analysis ────────────────────────────────────────────────────────
def analyze_pages(path: str, start: int, end: int, min_text_chars: int) -> list[dict[str, Any]]:
    """Extract text and classify pages [start, end) (0-based, end exclusive)."""
    from pypdf import PdfReader

    reader = PdfReader(path, strict=False)
    out: list[dict[str, Any]] = []
    for idx in range(start, min(end, len(reader.pages))):
        entry: dict[str, Any] = {"page": idx + 1, "text": "", "char_count": 0, "image_count": 0,
                                 "kind": "text", "error": None}
        try:
            page = reader.pages[idx]
            try:
                text = clean_text(page.extract_text() or "")
            except Exception as exc:
                text = ""
                entry["error"] = f"text extraction failed: {type(exc).__name__}"
            fields = _form_fields(page)
            if fields:
                entry["form_fields"] = fields
                form_text = "Form fields:\n" + "\n".join(f"{name}: {value}" for name, value in fields)
                text = f"{text}\n\n{form_text}".strip()
            entry["text"] = text
            entry["char_count"] = len(text)
            entry["image_count"] = _count_images(page)
        except Exception as exc:
            entry["error"] = f"page could not be read: {type(exc).__name__}"

        if entry["char_count"] >= min_text_chars:
            entry["kind"] = "text"
        elif entry["image_count"] > 0:
            entry["kind"] = "image_only"
        elif entry["char_count"] == 0:
            entry["kind"] = "blank"
        else:
            entry["kind"] = "text"  # a little text, no images: keep what we have
        out.append(entry)
    return out


def _count_images(page: Any, depth: int = 0) -> int:
    """Count image XObjects without decoding them (decoding is slow and a bomb risk)."""
    if depth > 3:
        return 0
    try:
        resources = page.get("/Resources")
        resources = resources.get_object() if resources is not None else None
        xobjects = resources.get("/XObject") if resources else None
        if not xobjects:
            return 0
        xobjects = xobjects.get_object()
        count = 0
        for name in list(xobjects.keys())[:500]:
            obj = xobjects[name].get_object()
            subtype = obj.get("/Subtype")
            if subtype == "/Image":
                count += 1
            elif subtype == "/Form":
                count += _count_images(obj, depth + 1)
        return count
    except Exception:
        return 0


def _form_fields(page: Any) -> list[list[str]]:
    """Filled-in AcroForm values on the page as [name, value] pairs.
    They live in widget annotations, not in the text layer, so extract_text() misses them."""
    try:
        annots = page.get("/Annots")
        if not annots:
            return []
        fields: list[list[str]] = []
        for ref in list(annots.get_object())[:500]:
            annot = ref.get_object()
            if annot.get("/Subtype") != "/Widget":
                continue
            name = annot.get("/T")
            value = annot.get("/V")
            parent = annot.get("/Parent")
            if parent is not None:  # kids of a field carry name/value on the parent
                parent = parent.get_object()
                name = name or parent.get("/T")
                value = value if value is not None else parent.get("/V")
            if value in (None, "", "/Off"):
                continue
            fields.append([clean_text(str(name or "field")), clean_text(str(value).lstrip("/"))])
        return fields
    except Exception:
        return []


# ── splitting ────────────────────────────────────────────────────────────────
def split_pages(path: str, ranges: list[tuple[int, int]]) -> list[bytes]:
    """Return one standalone PDF (bytes) per [start, end) page range (0-based)."""
    from pypdf import PdfReader, PdfWriter

    reader = PdfReader(path, strict=False)
    outputs: list[bytes] = []
    for start, end in ranges:
        writer = PdfWriter()
        for idx in range(start, end):
            writer.add_page(reader.pages[idx])
        try:
            writer.compress_identical_objects()
        except Exception:
            pass
        buf = io.BytesIO()
        writer.write(buf)
        outputs.append(buf.getvalue())
    return outputs


def extract_text_from_bytes(data: bytes) -> list[str]:
    """Per-page text of an in-memory PDF (used by the mock LLM provider)."""
    from pypdf import PdfReader

    reader = PdfReader(io.BytesIO(data), strict=False)
    texts = []
    for page in reader.pages:
        try:
            texts.append(clean_text(page.extract_text() or ""))
        except Exception:
            texts.append("")
    return texts
