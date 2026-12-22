"""Interface commune pour tous les extracteurs (connexion -> parsing -> nettoyage)."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from data_extractor.domain.cleaner import (
    build_record_id,
    clean_html_text,
    hash_pii,
    normalize_datetime,
)
from data_extractor.domain.exceptions import ConfigurationError
from data_extractor.domain.models import ImageAsset, MultimodalRecord

__all__ = ["BaseExtractor", "ConfigurationError", "RawItem"]


@dataclass(frozen=True, slots=True)
class RawItem:
    """Structure intermédiaire produite par l'étape de parsing avant nettoyage."""

    title: str
    raw_text: str
    url: str
    published_raw: str | None = None
    language: str | None = None
    author: str | None = None
    label: str | None = None
    image_urls: tuple[str, ...] = ()


class BaseExtractor(ABC):
    """Contrat commun des extracteurs : séparation stricte connexion / parsing / nettoyage."""

    source_name: str
    source_type: str

    @abstractmethod
    def connect(self) -> Any:
        """Établit la connexion à la source distante et récupère la réponse brute."""

    @abstractmethod
    def parse(self, raw_payload: Any, *, max_items: int = 20) -> list[RawItem]:
        """Extrait des items structurés (texte + URLs d'images) depuis la réponse brute."""

    def clean(self, raw_item: RawItem, *, pii_hash_salt: str) -> MultimodalRecord:
        """Nettoie un item brut et produit un MultimodalRecord normalisé."""
        clean_title = clean_html_text(raw_item.title)
        clean_text = clean_html_text(raw_item.raw_text)
        canonical_url = raw_item.url.strip()
        published_iso = normalize_datetime(raw_item.published_raw)
        author_hash = hash_pii(raw_item.author, salt=pii_hash_salt)
        dedup_images = tuple(
            ImageAsset(url=img_url)
            for img_url in dict.fromkeys(u.strip() for u in raw_item.image_urls if u.strip())
        )

        return MultimodalRecord(
            record_id=build_record_id(self.source_name, canonical_url),
            source=self.source_name,
            source_type=self.source_type,
            title=clean_title,
            text=clean_text,
            url=canonical_url,
            published_at=published_iso,
            language=raw_item.language,
            author_hash=author_hash,
            label=raw_item.label,
            images=dedup_images,
            extracted_at=datetime.now(tz=timezone.utc).isoformat(),
        )
