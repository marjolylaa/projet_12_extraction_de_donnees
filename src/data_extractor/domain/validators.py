"""Règles de validation stricte (allowlists, anti-SSRF, types MIME d'images)."""

from __future__ import annotations

import ipaddress
import re
from urllib.parse import urlparse

from data_extractor.domain.exceptions import ValidationError

__all__ = [
    "ALLOWED_IMAGE_MIME_TYPES",
    "MIME_TO_EXTENSION",
    "ValidationError",
    "normalize_to_public_https_url",
    "validate_cli_query",
    "validate_image_content_type",
    "validate_language_code",
    "validate_public_https_url",
]


ALLOWED_IMAGE_MIME_TYPES: frozenset[str] = frozenset(
    {
        "image/jpeg",
        "image/jpg",
        "image/png",
        "image/webp",
        "image/gif",
    }
)

MIME_TO_EXTENSION: dict[str, str] = {
    "image/jpeg": ".jpg",
    "image/jpg": ".jpg",
    "image/png": ".png",
    "image/webp": ".webp",
    "image/gif": ".gif",
}

_CLI_QUERY_PATTERN = re.compile(r"^[\w\s\-'À-ÿ]{1,120}$", re.UNICODE)
_LANG_CODE_PATTERN = re.compile(r"^[a-zA-Z]{2}$")
_BLOCKED_HOSTNAMES: frozenset[str] = frozenset(
    {
        "localhost",
        "localhost.localdomain",
        "ip6-localhost",
        "metadata.google.internal",
    }
)


def _is_private_or_reserved_ip(hostname: str) -> bool:
    """Détecte si un hôte est une adresse IP privée, loopback ou link-local (anti-SSRF)."""
    try:
        ip = ipaddress.ip_address(hostname)
    except ValueError:
        return False
    return (
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_unspecified
    )


def validate_public_https_url(
    url: str,
    *,
    allowed_domains: tuple[str, ...] | None = None,
) -> str:
    """Valide qu'une URL est strictement HTTPS, publique et conforme à une allowlist éventuelle."""
    candidate = url.strip()
    if not candidate:
        raise ValidationError("URL vide rejetée.")

    parsed = urlparse(candidate)
    if parsed.scheme.lower() != "https":
        raise ValidationError(f"Schéma non autorisé (HTTPS requis) : {parsed.scheme!r}")

    hostname = (parsed.hostname or "").lower().strip(".")
    if not hostname:
        raise ValidationError("Nom d'hôte absent dans l'URL.")

    if hostname in _BLOCKED_HOSTNAMES or hostname.endswith(".local"):
        raise ValidationError(f"Hôte interne interdit : {hostname!r}")

    if _is_private_or_reserved_ip(hostname):
        raise ValidationError(f"Adresse IP privée ou réservée interdite : {hostname!r}")

    if allowed_domains is not None:
        normalized_allowlist = tuple(d.lower().lstrip(".") for d in allowed_domains)
        if not any(
            hostname == domain or hostname.endswith(f".{domain}")
            for domain in normalized_allowlist
        ):
            raise ValidationError(f"Domaine hors liste blanche : {hostname!r}")

    return candidate


def normalize_to_public_https_url(
    raw_url: str,
    *,
    allowed_domains: tuple[str, ...] | None = None,
) -> str:
    """Promeut une URL HTTP publique en HTTPS puis applique la validation anti-SSRF stricte."""
    candidate = raw_url.strip()
    if not candidate:
        raise ValidationError("URL vide rejetée.")
    if candidate.lower().startswith("http://"):
        candidate = "https://" + candidate[7:]
    return validate_public_https_url(candidate, allowed_domains=allowed_domains)


def validate_image_content_type(content_type: str | None) -> str | None:
    """Normalise et vérifie qu'un en-tête Content-Type correspond à une image bitmap autorisée."""
    if not content_type:
        return None
    mime = content_type.split(";", maxsplit=1)[0].strip().lower()
    if mime in ALLOWED_IMAGE_MIME_TYPES:
        return mime
    return None


def validate_cli_query(query: str) -> str:
    """Valide une requête de recherche CLI via une allowlist regex."""
    cleaned = query.strip()
    if not cleaned or not _CLI_QUERY_PATTERN.fullmatch(cleaned):
        raise ValidationError(
            "La requête contient des caractères non autorisés ou dépasse 120 caractères."
        )
    return cleaned


def validate_language_code(language: str) -> str:
    """Valide un code langue ISO 639-1 sur 2 lettres (ex: 'fr', 'en')."""
    cleaned = language.strip()
    if not _LANG_CODE_PATTERN.fullmatch(cleaned):
        raise ValidationError("Code langue invalide : format attendu sur 2 lettres (ex: 'fr').")
    return cleaned.lower()
