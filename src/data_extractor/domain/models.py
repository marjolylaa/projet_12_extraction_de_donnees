"""Modèles de données immuables pour le pipeline d'extraction multimodale."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from data_extractor.domain.cleaner import sanitize_csv_cell


@dataclass(frozen=True, slots=True)
class ImageAsset:
    """Représente un lien d'image vérifié (et éventuellement téléchargé localement)."""

    url: str
    accessible: bool = False
    status_code: int | None = None
    content_type: str | None = None
    content_length: int | None = None
    local_path: str | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Convertit l'actif image en dictionnaire sérialisable JSON."""
        return {
            "url": self.url,
            "accessible": self.accessible,
            "status_code": self.status_code,
            "content_type": self.content_type,
            "content_length": self.content_length,
            "local_path": self.local_path,
            "error": self.error,
        }


@dataclass(frozen=True, slots=True)
class MultimodalRecord:
    """Enregistrement unifié (texte + image + métadonnées) indépendant de la source."""

    record_id: str
    source: str
    source_type: str
    title: str
    text: str
    url: str
    published_at: str | None
    language: str | None
    author_hash: str | None
    label: str | None
    images: tuple[ImageAsset, ...]
    extracted_at: str

    def to_dict(self) -> dict[str, Any]:
        """Convertit l'enregistrement complet en dictionnaire prêt pour JSON."""
        return {
            "record_id": self.record_id,
            "source": self.source,
            "source_type": self.source_type,
            "title": self.title,
            "text": self.text,
            "url": self.url,
            "published_at": self.published_at,
            "language": self.language,
            "author_hash": self.author_hash,
            "label": self.label,
            "images": [img.to_dict() for img in self.images],
            "extracted_at": self.extracted_at,
        }

    def to_flat_csv_row(self) -> dict[str, str]:
        """Aplatit l'enregistrement pour l'export CSV avec protection anti-injection de formules."""
        primary = self.images[0] if self.images else None
        raw_row: dict[str, str] = {
            "record_id": self.record_id,
            "source": self.source,
            "source_type": self.source_type,
            "title": self.title,
            "text": self.text,
            "url": self.url,
            "published_at": self.published_at or "",
            "language": self.language or "",
            "author_hash": self.author_hash or "",
            "label": self.label or "",
            "image_count": str(len(self.images)),
            "image_url": primary.url if primary else "",
            "image_accessible": str(primary.accessible) if primary else "False",
            "image_content_type": (primary.content_type or "") if primary else "",
            "image_local_path": (primary.local_path or "") if primary else "",
            "extracted_at": self.extracted_at,
        }
        return {key: sanitize_csv_cell(value) for key, value in raw_row.items()}


@dataclass(frozen=True, slots=True)
class ExtractionConfig:
    """Paramètres configurables d'une exécution du pipeline."""

    sources: tuple[str, ...]
    output_dir: Path
    max_items_per_source: int = 20
    language: str = "fr"
    query: str | None = None
    download_images: bool = False
    verify_images: bool = True
    only_with_accessible_image: bool = False
    request_timeout_s: float = 10.0
    rate_limit_delay_s: float = 1.0
    max_image_bytes: int = 10 * 1024 * 1024  # 10 Mio max par image
    pii_hash_salt: str = "default-dev-salt"
    user_agent: str = "DataExtractor/0.1 (+https://example.local/contact)"


@dataclass(slots=True)
class SourceSummary:
    """Statistiques d'audit pour une source donnée."""

    source: str
    fetched: int = 0
    saved: int = 0
    accessible_images: int = 0
    downloaded_images: int = 0
    errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Convertit le résumé de source en dictionnaire JSON."""
        return {
            "source": self.source,
            "fetched": self.fetched,
            "saved": self.saved,
            "accessible_images": self.accessible_images,
            "downloaded_images": self.downloaded_images,
            "errors": list(self.errors),
        }
