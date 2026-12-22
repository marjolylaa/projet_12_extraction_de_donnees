"""Lecture sécurisée (JSON/CSV) et export structuré des données transformées."""

from __future__ import annotations

import csv
import hashlib
import json
import logging
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from data_extractor.domain.transform_models import (
    TRANSFORM_SCHEMA_VERSION,
    TRANSFORMED_CSV_FIELDNAMES,
    TransformedRecord,
    TransformReport,
)

logger = logging.getLogger("data_extractor.transform_io")

ALLOWED_INPUT_SUFFIXES: frozenset[str] = frozenset({".json", ".csv"})


def lire_donnees_brutes(input_path: Path) -> list[dict[str, Any]]:
    """Lit un jeu de données brut (JSON ou CSV uniquement — zéro désérialisation non sûre)."""
    if not input_path.is_file():
        raise FileNotFoundError(f"Fichier d'entrée introuvable : {input_path}")

    suffix = input_path.suffix.lower()
    if suffix not in ALLOWED_INPUT_SUFFIXES:
        raise ValueError(
            f"Format d'entrée non autorisé ({suffix!r}). Formats acceptés : .json, .csv."
        )

    if suffix == ".json":
        raw_content = json.loads(input_path.read_text(encoding="utf-8"))
        if isinstance(raw_content, dict) and isinstance(raw_content.get("records"), list):
            records = [item for item in raw_content["records"] if isinstance(item, dict)]
        elif isinstance(raw_content, list):
            records = [item for item in raw_content if isinstance(item, dict)]
        else:
            raise ValueError("Structure JSON non reconnue : clé 'records' ou liste attendue.")
        logger.info("Lecture JSON réussie : %d enregistrement(s) depuis %s", len(records), input_path)
        return records

    with input_path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        rows: list[dict[str, Any]] = [dict(row) for row in reader]
    logger.info("Lecture CSV réussie : %d ligne(s) depuis %s", len(rows), input_path)
    return rows


def calcule_hash_reproductibilite(records: Sequence[TransformedRecord]) -> str:
    """Calcule un SHA-256 déterministe sur l'ensemble trié des enregistrements transformés."""
    canonical_json = json.dumps(
        [rec.to_dict() for rec in records],
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()


def exporter_donnees_transformees(
    records: Sequence[TransformedRecord],
    report: TransformReport,
    output_dir: Path,
) -> tuple[Path, Path, str]:
    """Exporte les données transformées en JSON (avec audit) et CSV sécurisé."""
    output_dir.mkdir(parents=True, exist_ok=True)
    repro_hash = calcule_hash_reproductibilite(records)

    json_path = output_dir / "dataset_transformed.json"
    json_payload = {
        "schema_version": TRANSFORM_SCHEMA_VERSION,
        "generated_at": datetime.now(tz=timezone.utc).isoformat(),
        "reproducibility_hash": repro_hash,
        "total_records": len(records),
        "report": report.to_dict(),
        "records": [rec.to_dict() for rec in records],
    }
    json_path.write_text(
        json.dumps(json_payload, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    csv_path = output_dir / "dataset_transformed.csv"
    with csv_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=TRANSFORMED_CSV_FIELDNAMES)
        writer.writeheader()
        for rec in records:
            writer.writerow(rec.to_csv_row())

    logger.info(
        "Export terminé : JSON=%s | CSV=%s | hash=%s",
        json_path,
        csv_path,
        repro_hash[:12],
    )
    return json_path, csv_path, repro_hash
