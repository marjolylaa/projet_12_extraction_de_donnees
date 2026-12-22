"""Configuration de journalisation structurée avec masquage automatique des secrets et PII."""

from __future__ import annotations

import logging
import re
from pathlib import Path

_SENSITIVE_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    # Jetons Bearer / JWT (évalué avant la règle générique Authorization:)
    (
        re.compile(r"(?i)\bBearer\s+[A-Za-z0-9\-._~+/]+=*"),
        "Bearer [REDACTED]",
    ),
    # Paramètres d'URL ou paires clé=valeur sensibles (apikey, token, secret, password)
    (
        re.compile(
            r"(?i)(apikey|api_key|token|secret|password|passwd|authorization)\s*([=:])\s*([^\s&,;\"']+)"
        ),
        r"\1\2[REDACTED]",
    ),
    # Adresses e-mail (PII)
    (
        re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"),
        "[REDACTED]",
    ),
)


def redact_sensitive_text(message: str) -> str:
    """Remplace les secrets, jetons et adresses e-mail par [REDACTED]."""
    sanitized = message
    for pattern, replacement in _SENSITIVE_PATTERNS:
        sanitized = pattern.sub(replacement, sanitized)
    return sanitized


class SensitiveDataFilter(logging.Filter):
    """Filtre de logging garantissant qu'aucun secret ou PII n'est écrit en clair."""

    def filter(self, record: logging.LogRecord) -> bool:
        rendered = record.getMessage()
        record.msg = redact_sensitive_text(rendered)
        record.args = ()
        return True


def configure_logging(
    *,
    level: str = "INFO",
    log_file: Path | None = None,
    logger_name: str = "data_extractor",
) -> logging.Logger:
    """Configure un logger sécurisé avec sortie console et fichier d'audit optionnel."""
    logger = logging.getLogger(logger_name)
    numeric_level = getattr(logging, level.upper(), logging.INFO)
    logger.setLevel(numeric_level)
    logger.propagate = False

    # Réinitialise proprement les handlers existants pour éviter les doublons
    for existing in list(logger.handlers):
        existing.close()
        logger.removeHandler(existing)

    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S%z",
    )
    redaction_filter = SensitiveDataFilter()

    stream_handler = logging.StreamHandler()
    stream_handler.setLevel(numeric_level)
    stream_handler.setFormatter(formatter)
    stream_handler.addFilter(redaction_filter)
    logger.addHandler(stream_handler)

    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setLevel(numeric_level)
        file_handler.setFormatter(formatter)
        file_handler.addFilter(redaction_filter)
        logger.addHandler(file_handler)

    return logger
