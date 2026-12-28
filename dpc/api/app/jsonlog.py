import json
import os
import sys
from datetime import UTC, datetime

from . import config


def _container_stdout():
    """Ray starts its worker processes with stdout redirected to its own log files, so their lines
    (fault.hit of a Ray task, O3.3/O3.4) would not reach `docker compose logs ray-worker`. Such a
    process also writes each line to the stdout of the container's main process."""
    try:
        own, main = os.fstat(sys.stdout.fileno()), os.stat("/proc/1/fd/1")
    except (OSError, ValueError, AttributeError):
        return None
    if (own.st_dev, own.st_ino) == (main.st_dev, main.st_ino):
        return None
    try:
        return open("/proc/1/fd/1", "a", buffering=1, encoding="utf-8")
    except OSError:
        return None


_extra = _container_stdout()


def log(event: str, **fields: object) -> None:
    line = {
        "time": datetime.now(UTC).isoformat(timespec="milliseconds"),
        "instance": config.INSTANCE,
        "event": event,
    }
    line.update(fields)
    text = json.dumps(line, ensure_ascii=False, default=str) + "\n"
    sys.stdout.write(text)
    sys.stdout.flush()
    if _extra is not None:
        _extra.write(text)
        _extra.flush()
