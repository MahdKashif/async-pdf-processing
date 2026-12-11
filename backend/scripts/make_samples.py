"""Generate sample PDFs that exercise every edge case the pipeline handles.

Usage:  python backend/scripts/make_samples.py [output_dir]   (default: samples/)
Requires: reportlab, pillow, pikepdf (all in backend/requirements-dev.txt)
"""

from __future__ import annotations

import io
import sys
from pathlib import Path

import pikepdf
from PIL import Image, ImageDraw, ImageFont
from reportlab.lib.pagesizes import A4
from reportlab.lib.units import cm
from reportlab.pdfgen import canvas

OUT = Path(sys.argv[1] if len(sys.argv) > 1 else "samples")
W, H = A4

PARAGRAPHS = [
    "Redis Streams provide an append-only log with consumer groups, which makes them a natural fit for "
    "distributing work across many processes. Each message is delivered to exactly one consumer in a group "
    "and stays in a pending list until it is acknowledged.",
    "If a consumer crashes before acknowledging, the message is not lost. Another consumer can claim it once "
    "it has been idle for longer than a configured visibility timeout, which gives at-least-once delivery.",
    "Large language models can convert documents into structured Markdown, including tables and headings. "
    "Because models have output limits, long documents are split into chunks that are processed independently.",
    "Rate limits on free API tiers are enforced per key, so a shared limiter coordinates all workers. When the "
    "provider signals that the limit was reached, every worker pauses for the advised period.",
]


def _text_page(c: canvas.Canvas, title: str, page_no: int, extra: list[str] | None = None) -> None:
    c.setFont("Helvetica-Bold", 18)
    c.drawString(2 * cm, H - 2.5 * cm, title)
    y = H - 4 * cm
    c.setFont("Helvetica", 11)
    for para in (extra or []) + PARAGRAPHS:
        for line in _wrap(para, 95):
            c.drawString(2 * cm, y, line)
            y -= 14
        y -= 10
    c.setFont("Helvetica-Bold", 13)
    c.drawString(2 * cm, y - 6, "Key Takeaways")
    c.setFont("Helvetica", 11)
    y -= 26
    for item in ("Messages are acknowledged only after results are stored.",
                 "Stuck messages are reclaimed automatically.",
                 "Each page records which method produced it."):
        c.drawString(2.4 * cm, y, f"• {item}")
        y -= 15
    c.setFont("Helvetica", 9)
    c.drawString(W / 2, 1.5 * cm, str(page_no))


def _wrap(text: str, width: int) -> list[str]:
    words, lines, cur = text.split(), [], ""
    for w in words:
        if len(cur) + len(w) + 1 > width:
            lines.append(cur)
            cur = w
        else:
            cur = f"{cur} {w}".strip()
    if cur:
        lines.append(cur)
    return lines


def _scan_image(lines: list[str]) -> bytes:
    """A 'scanned' page: text rendered into a bitmap, so there is no text layer."""
    img = Image.new("L", (1240, 1754), 245)
    draw = ImageDraw.Draw(img)
    try:
        font = ImageFont.truetype("DejaVuSans.ttf", 34)
    except OSError:
        font = ImageFont.load_default()
    y = 150
    for line in lines:
        draw.text((120, y), line, fill=20, font=font)
        y += 60
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


def _draw_scan(c: canvas.Canvas, lines: list[str]) -> None:
    from reportlab.lib.utils import ImageReader
    c.drawImage(ImageReader(io.BytesIO(_scan_image(lines))), 0, 0, width=W, height=H)


def text_report(path: Path) -> None:
    c = canvas.Canvas(str(path), pagesize=A4)
    c.setTitle("Async Processing Report")
    for i, title in enumerate(["Introduction", "Queue Design", "Failure Handling", "Conclusion"], start=1):
        _text_page(c, title, i)
        c.showPage()
    c.save()


def scanned(path: Path) -> None:
    c = canvas.Canvas(str(path), pagesize=A4)
    _draw_scan(c, ["INVOICE #2026-104", "", "Customer: Example Ltd", "Amount due: 1,250.00 EUR",
                   "Due date: 30 November 2026", "", "Thank you for your business."])
    c.showPage()
    c.save()


def mixed(path: Path) -> None:
    c = canvas.Canvas(str(path), pagesize=A4)
    _text_page(c, "Digital Page", 1)
    c.showPage()
    _draw_scan(c, ["SCANNED APPENDIX", "", "This page is an image only.", "PyPDF cannot read it."])
    c.showPage()
    c.showPage()  # blank page
    _text_page(c, "Back To Text", 4)
    c.showPage()
    c.save()


def long_document(path: Path, pages: int = 60) -> None:
    c = canvas.Canvas(str(path), pagesize=A4)
    for i in range(1, pages + 1):
        _text_page(c, f"Chapter {i}", i, [f"This is chapter {i} of {pages}. It exists to exercise chunking."])
        c.showPage()
    c.save()


def form(path: Path) -> None:
    c = canvas.Canvas(str(path), pagesize=A4)
    c.setFont("Helvetica-Bold", 16)
    c.drawString(2 * cm, H - 2.5 * cm, "Registration Form")
    c.setFont("Helvetica", 11)
    form_ = c.acroForm
    for i, (label, value) in enumerate([("Name", "Ada Lovelace"), ("Email", "ada@example.com"),
                                        ("Country", "United Kingdom")]):
        y = H - (4 + i * 1.5) * cm
        c.drawString(2 * cm, y + 4, f"{label}:")
        form_.textfield(name=label.lower(), value=value, x=5 * cm, y=y, width=10 * cm, height=18)
    c.showPage()
    c.save()


def encrypted(src: Path, dst: Path, user_password: str, owner_password: str) -> None:
    with pikepdf.open(src) as pdf:
        pdf.save(dst, encryption=pikepdf.Encryption(user=user_password, owner=owner_password,
                                                    allow=pikepdf.Permissions(extract=False)))


def corrupt(src: Path, dst: Path) -> None:
    data = bytearray(src.read_bytes())
    xref = data.rfind(b"xref")
    data[xref:xref + 40] = b"%" * 40  # destroy the xref table; qpdf can rebuild it
    dst.write_bytes(bytes(data))


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    text_report(OUT / "01_text_report.pdf")
    scanned(OUT / "02_scanned_invoice.pdf")
    mixed(OUT / "03_mixed_text_scan_blank.pdf")
    long_document(OUT / "04_long_60_pages.pdf")
    form(OUT / "05_filled_form.pdf")
    encrypted(OUT / "01_text_report.pdf", OUT / "06_password_secret.pdf", "secret", "owner-secret")
    encrypted(OUT / "01_text_report.pdf", OUT / "07_owner_restricted.pdf", "", "owner-only")
    corrupt(OUT / "01_text_report.pdf", OUT / "08_damaged_xref.pdf")
    (OUT / "09_not_really_a.pdf").write_text("This is plain text with a .pdf extension.\n")
    (OUT / "10_truncated.pdf").write_bytes((OUT / "01_text_report.pdf").read_bytes()[:400])
    (OUT / "11_empty.pdf").write_bytes(b"")
    for p in sorted(OUT.iterdir()):
        print(f"{p.name:32s} {p.stat().st_size:>9,d} bytes")


if __name__ == "__main__":
    main()
