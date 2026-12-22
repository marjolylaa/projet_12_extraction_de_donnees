"""Sauvegarde structurée et sécurisée des données multimodales (JSON + CSV)."""

from __future__ import annotations

import csv
import json
import logging
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path

from data_extractor.domain.models import MultimodalRecord, SourceSummary

logger = logging.getLogger("data_extractor.storage")

SCHEMA_VERSION = "1.0"

CSV_FIELDNAMES: tuple[str, ...] = (
    "record_id",
    "source",
    "source_type",
    "title",
    "text",
    "url",
    "published_at",
    "language",
    "author_hash",
    "label",
    "image_count",
    "image_url",
    "image_accessible",
    "image_content_type",
    "image_local_path",
    "extracted_at",
)


def save_records_json(
    records: Sequence[MultimodalRecord],
    summaries: Sequence[SourceSummary],
    output_path: Path,
) -> Path:
    """Sauvegarde les enregistrements et le rapport d'audit au format JSON UTF-8."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "schema_version": SCHEMA_VERSION,
        "generated_at": datetime.now(tz=timezone.utc).isoformat(),
        "total_records": len(records),
        "sources_summary": [summary.to_dict() for summary in summaries],
        "records": [record.to_dict() for record in records],
    }
    output_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    logger.info("Sauvegarde JSON terminée : %s (%d enregistrements)", output_path, len(records))
    return output_path


def save_records_csv(
    records: Sequence[MultimodalRecord],
    output_path: Path,
) -> Path:
    """Sauvegarde la vue tabulaire aplatie au format CSV UTF-8 (anti-injection de formules)."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_FIELDNAMES)
        writer.writeheader()
        for record in records:
            writer.writerow(record.to_flat_csv_row())

    logger.info("Sauvegarde CSV terminée : %s (%d lignes)", output_path, len(records))
    return output_path
