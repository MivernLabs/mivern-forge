import signal
from pathlib import Path


def prepare() -> int:
    print("Preparing input")
    return 6


def double(value: int) -> int:
    readiness = Path("ready.txt")
    if not readiness.is_file():
        raise ValueError("Waiting for ready.txt")
    if readiness.read_text(encoding="utf-8").strip() == "interrupt":
        signal.raise_signal(signal.SIGINT)
    print("Doubling input")
    return value * 2
