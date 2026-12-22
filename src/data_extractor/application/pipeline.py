"""Orchestrateur du pipeline : connexion -> parsing -> nettoyage -> vérification images -> sauvegarde."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from urllib.parse import urlparse

from data_extractor.domain.models import (
    ExtractionConfig,
    ImageAsset,
    MultimodalRecord,
    SourceSummary,
)
from data_extractor.domain.validators import ValidationError, validate_public_https_url
from data_extractor.infrastructure.extractors.base import BaseExtractor
from data_extractor.infrastructure.http_client import SecureHttpClient
from data_extractor.infrastructure.storage import (
    save_records_csv,
    save_records_json,
)

logger = logging.getLogger("data_extractor.pipeline")


@dataclass(frozen=True, slots=True)
class PipelineResult:
    """Résultat complet d'une exécution du pipeline."""

    records: tuple[MultimodalRecord, ...]
    summaries: tuple[SourceSummary, ...]
    json_path: Path
    csv_path: Path


class MultimodalExtractionPipeline:
    """Orchestre les extracteurs configurés avec tolérance aux pannes et audit structuré."""

    def __init__(
        self,
        *,
        extractors: Sequence[BaseExtractor],
        http_client: SecureHttpClient,
        config: ExtractionConfig,
    ) -> None:
        self._extractors = tuple(extractors)
        self._http = http_client
        self._config = config

    def _check_image_offline(self, url: str) -> ImageAsset:
        """Validation hors-ligne rapide (HTTPS + anti-SSRF + extension) quand verify_images=False."""
        ext_to_mime = {
            ".jpg": "image/jpeg",
            ".jpeg": "image/jpeg",
            ".png": "image/png",
            ".webp": "image/webp",
            ".gif": "image/gif",
        }
        try:
            safe_url = validate_public_https_url(url)
        except ValidationError as exc:
            return ImageAsset(url=url, accessible=False, error=str(exc))

        path_lower = urlparse(safe_url).path.lower()
        inferred_mime = next(
            (mime for ext, mime in ext_to_mime.items() if path_lower.endswith(ext)),
            "image/jpeg",
        )
        return ImageAsset(
            url=safe_url,
            accessible=True,
            status_code=None,
            content_type=inferred_mime,
        )

    def _process_images(
        self,
        record: MultimodalRecord,
        summary: SourceSummary,
    ) -> tuple[ImageAsset, ...]:
        """Vérifie l'accessibilité de chaque image (HTTP ou hors-ligne) et télécharge si activé."""
        images_dir = self._config.output_dir / "images"
        verified: list[ImageAsset] = []

        for idx, img in enumerate(record.images, start=1):
            checked = (
                self._http.check_image_url(img.url)
                if self._config.verify_images
                else self._check_image_offline(img.url)
            )
            if checked.accessible:
                summary.accessible_images += 1
                if self._config.download_images:
                    checked = self._http.download_image(
                        checked,
                        dest_dir=images_dir,
                        filename_stem=f"{record.record_id}_{idx}",
                    )
                    if checked.local_path is not None:
                        summary.downloaded_images += 1
            verified.append(checked)

        return tuple(verified)

    def _run_single_extractor(
        self,
        extractor: BaseExtractor,
        seen_ids: set[str],
    ) -> tuple[list[MultimodalRecord], SourceSummary]:
        summary = SourceSummary(source=extractor.source_name)
        collected: list[MultimodalRecord] = []

        try:
            raw_payload = extractor.connect()
            raw_items = extractor.parse(
                raw_payload,
                max_items=self._config.max_items_per_source,
            )
            summary.fetched = len(raw_items)
        except Exception as exc:
            error_msg = f"Échec sur la source {extractor.source_name} ({type(exc).__name__}): {exc}"
            logger.error(error_msg)
            summary.errors.append(error_msg)
            return collected, summary

        for raw_item in raw_items:
            try:
                record = extractor.clean(raw_item, pii_hash_salt=self._config.pii_hash_salt)
                if record.record_id in seen_ids:
                    continue

                verified_images = self._process_images(record, summary)
                enriched_record = replace(record, images=verified_images)

                if self._config.only_with_accessible_image and not any(
                    img.accessible for img in verified_images
                ):
                    continue

                seen_ids.add(enriched_record.record_id)
                collected.append(enriched_record)
                summary.saved += 1
            except Exception as exc:
                item_err = f"Erreur sur un item de {extractor.source_name} ({type(exc).__name__})"
                logger.warning(item_err)
                summary.errors.append(item_err)

        return collected, summary

    def run(self) -> PipelineResult:
        """Exécute l'ensemble du pipeline et sauvegarde les sorties JSON et CSV."""
        logger.info(
            "Démarrage du pipeline multimodal (%d source(s), download_images=%s)",
            len(self._extractors),
            self._config.download_images,
        )
        all_records: list[MultimodalRecord] = []
        summaries: list[SourceSummary] = []
        seen_ids: set[str] = set()

        for extractor in self._extractors:
            source_records, summary = self._run_single_extractor(extractor, seen_ids)
            all_records.extend(source_records)
            summaries.append(summary)

        json_path = save_records_json(
            all_records,
            summaries,
            self._config.output_dir / "dataset.json",
        )
        csv_path = save_records_csv(
            all_records,
            self._config.output_dir / "dataset.csv",
        )

        logger.info(
            "Pipeline terminé : %d enregistrement(s) sauvegardé(s) dans %s",
            len(all_records),
            self._config.output_dir,
        )
        return PipelineResult(
            records=tuple(all_records),
            summaries=tuple(summaries),
            json_path=json_path,
            csv_path=csv_path,
        )
