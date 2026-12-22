"""Fonctions pures de nettoyage texte/HTML, normalisation temporelle et protection PII/CSV."""

from __future__ import annotations

import hashlib
import html
import re
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

from bs4 import BeautifulSoup

_WHITESPACE_RE = re.compile(r"\s+")
_CSV_DANGEROUS_PREFIXES: tuple[str, ...] = ("=", "+", "-", "@", "\t", "\r")


def clean_html_text(raw_html: str | None) -> str:
    """Supprime balises HTML, scripts/styles, entités et espaces multiples."""
    if not raw_html or not raw_html.strip():
        return ""

    soup = BeautifulSoup(raw_html, "html.parser")
    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()

    text = soup.get_text(separator=" ")
    text = html.unescape(text).replace("\xa0", " ")
    return _WHITESPACE_RE.sub(" ", text).strip()


def normalize_datetime(raw_date: str | None) -> str | None:
    """Convertit une date RFC 2822 (RSS), ISO 8601 (API) ou timestamp UNIX vers ISO 8601 UTC."""
    if not raw_date or not raw_date.strip():
        return None

    candidate = raw_date.strip()

    # 1. Tentative timestamp UNIX (ex: "1553874200.0" dans Fakeddit)
    try:
        epoch = float(candidate)
        if 0.0 <= epoch <= 4102444800.0:  # Borné entre 1970 et 2100
            return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat()
    except (ValueError, OverflowError, OSError):
        pass

    # 2. Tentative RFC 2822 (flux RSS standard)
    try:
        dt = parsedate_to_datetime(candidate)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    except (TypeError, ValueError):
        pass

    # 2. Tentative ISO 8601 (ex: "2026-12-01 10:00:00" ou "2026-12-01T10:00:00Z")
    try:
        iso_candidate = candidate.replace("Z", "+00:00")
        dt = datetime.fromisoformat(iso_candidate)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    except ValueError:
        return None


def hash_pii(value: str | None, *, salt: str) -> str | None:
    """Pseudonymise une donnée personnelle (auteur, email) via SHA-256 salé."""
    if not value or not value.strip():
        return None
    normalized = value.strip().lower()
    payload = f"{salt}:{normalized}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def build_record_id(source: str, canonical_url: str) -> str:
    """Génère un identifiant déterministe (SHA-256 tronqué) pour la déduplication."""
    raw = f"{source.strip().lower()}::{canonical_url.strip()}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


def sanitize_csv_cell(value: str) -> str:
    """Neutralise les préfixes de formules tableur (protection anti-injection CSV)."""
    if value.startswith(_CSV_DANGEROUS_PREFIXES):
        return f"'{value}"
    return value
