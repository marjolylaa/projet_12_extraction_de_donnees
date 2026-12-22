"""Fabrique unique d'extracteurs (DRY) partagée entre la CLI et les tâches Airflow."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from pathlib import Path

from data_extractor.domain.exceptions import ConfigurationError
from data_extractor.domain.models import ExtractionConfig
from data_extractor.infrastructure.extractors.base import BaseExtractor
from data_extractor.infrastructure.extractors.fakeddit_dataset import (
    ALLOWED_FAKEDDIT_SPLITS,
    FakedditExtractor,
)
from data_extractor.infrastructure.extractors.newsdata_api import NewsDataExtractor
from data_extractor.infrastructure.extractors.rss_factcheck import (
    DEFAULT_RSS_FEEDS,
    RssFactCheckExtractor,
)
from data_extractor.infrastructure.http_client import SecureHttpClient

logger = logging.getLogger("data_extractor.extractors.factory")

AVAILABLE_SOURCES: tuple[str, ...] = (
    "rss_les_decodeurs",
    "rss_afp_factuel",
    "newsdata_api",
    "fakeddit",
)


def build_extractors(
    *,
    sources: Sequence[str],
    http_client: SecureHttpClient,
    config: ExtractionConfig,
    enrich_missing_images: bool = True,
    fakeddit_dir: Path = Path("data/Fakeddit"),
    fakeddit_split: str = "validate",
    seed: int = 42,
    newsdata_max_pages: int = 1,
    strict_missing_dataset: bool = True,
) -> list[BaseExtractor]:
    """Instancie la liste des extracteurs configurés sans duplication entre CLI et Airflow."""
    all_mode = "all" in sources
    selected = AVAILABLE_SOURCES if all_mode else tuple(dict.fromkeys(sources))
    extractors: list[BaseExtractor] = []

    for source_name in selected:
        if source_name in DEFAULT_RSS_FEEDS:
            extractors.append(
                RssFactCheckExtractor(
                    http_client=http_client,
                    feed=DEFAULT_RSS_FEEDS[source_name],
                    enrich_missing_images=enrich_missing_images,
                )
            )
        elif source_name == "newsdata_api":
            page_size = (
                10
                if config.max_items_per_source == 0
                else min(config.max_items_per_source, 10)
            )
            extractors.append(
                NewsDataExtractor(
                    http_client=http_client,
                    language=config.language,
                    query=config.query,
                    max_page_size=page_size,
                    max_pages=newsdata_max_pages,
                )
            )
        elif source_name == "fakeddit":
            tsv_file = fakeddit_dir / ALLOWED_FAKEDDIT_SPLITS[fakeddit_split]
            if not tsv_file.is_file():
                if all_mode or not strict_missing_dataset:
                    logger.warning("Source fakeddit ignorée : fichier absent (%s)", tsv_file)
                    continue
                raise ConfigurationError(
                    f"Fichier Fakeddit introuvable : {tsv_file}. "
                    "Vérifiez --fakeddit-dir et --fakeddit-split."
                )
            extractors.append(
                FakedditExtractor(
                    dataset_dir=fakeddit_dir,
                    split=fakeddit_split,
                    seed=seed,
                )
            )

    return extractors
