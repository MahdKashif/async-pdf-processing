"""File storage on the shared volume (API writes, workers read).

Files are always stored under server-generated names (`<job_id>.pdf`); the
user's filename is kept only as metadata, so path traversal or odd Unicode in
filenames can never touch the filesystem.
"""

from __future__ import annotations

import hashlib
import os
import shutil
import time
import uuid
from pathlib import Path

import aiofiles
import aiofiles.os
from fastapi import UploadFile

from app.core.config import Settings
from app.core.errors import InsufficientStorage

_READ_CHUNK = 1024 * 1024


class UploadTooLarge(Exception):
    pass


class Storage:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.root = Path(settings.storage_dir)
        self.tmp = self.root / "tmp"

    def ensure_dirs(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        self.tmp.mkdir(parents=True, exist_ok=True)

    def path_for(self, job_id: str) -> Path:
        return self.root / f"{job_id}.pdf"

    def new_tmp_path(self) -> Path:
        return self.tmp / f"{uuid.uuid4().hex}.upload"

    def check_free_space(self, incoming_bytes: int = 0) -> None:
        usage = shutil.disk_usage(self.root)
        needed = self.settings.min_free_disk_mb * 1024 * 1024 + incoming_bytes
        if usage.free < needed:
            raise InsufficientStorage("The server is low on disk space; try again later.")

    async def save_upload(self, upload: UploadFile, dest: Path, max_bytes: int) -> tuple[int, str, bytes]:
        """Stream an upload to disk. Returns (size, sha256, first_bytes).

        Never loads the whole file in memory; aborts as soon as `max_bytes` is exceeded.
        """
        digest = hashlib.sha256()
        size = 0
        head = b""
        try:
            async with aiofiles.open(dest, "wb") as out:
                while True:
                    chunk = await upload.read(_READ_CHUNK)
                    if not chunk:
                        break
                    size += len(chunk)
                    if size > max_bytes:
                        raise UploadTooLarge()
                    if len(head) < 1024:
                        head += chunk[: 1024 - len(head)]
                    digest.update(chunk)
                    await out.write(chunk)
        except BaseException:
            await self.remove(dest)
            raise
        return size, digest.hexdigest(), head

    async def remove(self, path: Path | str) -> None:
        try:
            await aiofiles.os.remove(path)
        except FileNotFoundError:
            pass
        except OSError:
            pass

    def stale_files(self, older_than_s: float) -> list[Path]:
        """Files (and abandoned tmp uploads) older than the threshold."""
        cutoff = time.time() - older_than_s
        result = []
        for directory in (self.root, self.tmp):
            if not directory.exists():
                continue
            for entry in os.scandir(directory):
                if entry.is_file() and entry.stat().st_mtime < cutoff:
                    result.append(Path(entry.path))
        return result
