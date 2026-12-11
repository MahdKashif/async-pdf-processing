"""Run PDF operations in an isolated, killable child process.

Why: a single malicious or pathological PDF can make PDF libraries spin
forever or allocate gigabytes. Running each operation in a fresh `spawn`ed
process gives us:
  * a hard wall-clock timeout (the child is SIGKILLed),
  * a hard memory cap (RLIMIT_AS) on Linux,
  * crash isolation (segfaults in C extensions do not kill the worker).

The cost is ~0.3s of process start-up per call, which is negligible next to
LLM latency and is amortised by analysing pages in ranges.
"""

from __future__ import annotations

import asyncio
import importlib
import multiprocessing as mp
from typing import Any

from app.core.logging import get_logger
from app.pdf.ops import PdfOpError

log = get_logger(__name__)

try:  # resource is POSIX-only
    import resource
except ImportError:  # pragma: no cover
    resource = None  # type: ignore[assignment]


class SandboxError(PdfOpError):
    pass


def _child(conn: Any, target: str, kwargs: dict[str, Any], mem_limit_mb: int) -> None:
    try:
        if resource is not None and mem_limit_mb > 0:
            limit = mem_limit_mb * 1024 * 1024
            try:
                resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
            except (ValueError, OSError):
                pass
        module_name, func_name = target.split(":")
        func = getattr(importlib.import_module(module_name), func_name)
        conn.send(("ok", func(**kwargs)))
    except PdfOpError as exc:
        conn.send(("error", exc.code, exc.message))
    except MemoryError:
        conn.send(("error", "pdf_too_complex", "The PDF needs more memory than allowed to process."))
    except RecursionError:
        conn.send(("error", "pdf_too_complex", "The PDF structure is too deeply nested to process."))
    except BaseException as exc:  # noqa: BLE001 - report everything to the parent
        conn.send(("error", "pdf_unreadable", f"{type(exc).__name__}: {str(exc)[:300]}"))
    finally:
        conn.close()


def run_sandboxed(target: str, kwargs: dict[str, Any], *, timeout_s: float, mem_limit_mb: int) -> Any:
    """Blocking call. `target` is "module.path:function"."""
    ctx = mp.get_context("spawn")
    parent_conn, child_conn = ctx.Pipe(duplex=False)
    proc = ctx.Process(target=_child, args=(child_conn, target, kwargs, mem_limit_mb), daemon=True)
    proc.start()
    child_conn.close()
    try:
        # Receive *before* joining: a large payload would otherwise deadlock on the pipe buffer.
        if not parent_conn.poll(timeout_s):
            raise SandboxError("pdf_too_complex",
                               f"Processing the PDF took longer than {int(timeout_s)}s and was stopped.")
        try:
            message = parent_conn.recv()
        except EOFError:
            code = proc.exitcode
            proc.join(1)
            code = proc.exitcode if proc.exitcode is not None else code
            raise SandboxError("pdf_too_complex",
                               f"The PDF processor crashed (exit code {code}); the file is likely malformed "
                               f"or exceeds the memory limit.") from None
    finally:
        if proc.is_alive():
            proc.kill()
        proc.join(5)
        parent_conn.close()

    if message[0] == "ok":
        return message[1]
    _, code, msg = message
    raise PdfOpError(code, msg)


async def run_sandboxed_async(target: str, kwargs: dict[str, Any], *, timeout_s: float,
                              mem_limit_mb: int) -> Any:
    return await asyncio.to_thread(run_sandboxed, target, kwargs, timeout_s=timeout_s,
                                   mem_limit_mb=mem_limit_mb)
