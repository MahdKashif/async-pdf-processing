"""Sandbox targets used by the tests (must be importable by the spawned child)."""
import time


def sleep(seconds: float) -> None:
    time.sleep(seconds)


def allocate(megabytes: int) -> int:
    blob = bytearray(megabytes * 1024 * 1024)
    return len(blob)
