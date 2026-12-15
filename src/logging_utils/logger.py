"""
Logging helpers for the scraper project.
"""

import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent

_LOG_MAX_BYTES = 50 * 1024 * 1024  # 50 MB per file
_LOG_BACKUP_COUNT = 5               # keep 5 rotated copies


def get_logger(
    name: str,
    log_dir: Path | None = None,
    log_filename: str = "scraper.log",
) -> logging.Logger:
    """
    Returns a logger configured with console and rotating file handlers.
    """

    if log_dir is None:
        log_dir = _PROJECT_ROOT / "logs"

    log_dir.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger

    logger.setLevel(logging.INFO)
    logger.propagate = False

    formatter = logging.Formatter(
        fmt="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    file_handler = RotatingFileHandler(
        log_dir / log_filename,
        maxBytes=_LOG_MAX_BYTES,
        backupCount=_LOG_BACKUP_COUNT,
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(formatter)
    logger.addHandler(stream_handler)

    return logger
