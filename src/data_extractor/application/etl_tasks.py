"""Fonctions modulaires des tâches ETL appelées directement par les PythonOperator d'Airflow."""

from __future__ import annotations

import json
import logging
import os
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from data_extractor.application.pipeline import MultimodalExtractionPipeline
from data_extractor.application.transform_pipeline import TransformationPipeline
from data_extractor.domain.models import ExtractionConfig
from data_extractor.domain.transform_models import (
    TransformConfig,
    TransformedRecord,
    TransformReport,
)
from data_extractor.infrastructure.crypto import FieldEncryptor
from data_extractor.infrastructure.db_loader import DatabaseConfig, PostgresMultimodalLoader
from data_extractor.infrastructure.env import get_pii_hash_salt
from data_extractor.infrastructure.extractors.factory import build_extractors
from data_extractor.infrastructure.http_client import SecureHttpClient

logger = logging.getLogger("data_extractor.etl_tasks")


class QualityGateError(RuntimeError):
    """Levée lorsque le lot transformé ne satisfait pas les seuils qualité avant chargement DB."""


def run_extract_task(
    *,
    sources: Sequence[str],
    output_dir: str,
    max_items: int = 5000,
    language: str = "fr",
    query: str | None = None,
    download_images: bool = False,
    verify_images: bool = True,
    rate_limit_delay_s: float = 1.0,
    newsdata_max_pages: int = 1,
    fakeddit_dir: str = "data/Fakeddit",
    fakeddit_split: str = "validate",
    seed: int = 42,
) -> dict[str, Any]:
    """Tâche 1 (Extract) : exécute MultimodalExtractionPipeline et retourne les métadonnées XCom."""
    out_path = Path(output_dir)
    config = ExtractionConfig(
        sources=tuple(sources),
        output_dir=out_path,
        max_items_per_source=max_items,
        language=language,
        query=query,
        download_images=download_images,
        verify_images=verify_images,
        rate_limit_delay_s=rate_limit_delay_s,
        pii_hash_salt=get_pii_hash_salt(),
        user_agent=os.environ.get(
            "EXTRACTOR_USER_AGENT",
            "DataExtractor/0.1 (+https://example.local/contact)",
        ),
    )
    http_client = SecureHttpClient(
        user_agent=config.user_agent,
        timeout_s=config.request_timeout_s,
        rate_limit_delay_s=config.rate_limit_delay_s,
        max_image_bytes=config.max_image_bytes,
    )

    extractors = build_extractors(
        sources=sources,
        http_client=http_client,
        config=config,
        fakeddit_dir=Path(fakeddit_dir),
        fakeddit_split=fakeddit_split,
        seed=seed,
        newsdata_max_pages=newsdata_max_pages,
        strict_missing_dataset=False,
    )

    t0 = time.perf_counter()
    pipeline = MultimodalExtractionPipeline(
        extractors=extractors,
        http_client=http_client,
        config=config,
    )
    result = pipeline.run()
    duration_s = round(time.perf_counter() - t0, 3)
    return {
        "raw_json_path": str(result.json_path),
        "raw_csv_path": str(result.csv_path),
        "extracted_records": len(result.records),
        "duration_s": duration_s,
    }


def run_transform_task(
    *,
    raw_json_path: str,
    processed_dir: str,
    min_text_words: int = 3,
    only_multimodal: bool = False,
) -> dict[str, Any]:
    """Tâche 2 (Transform) : réutilise directement TransformationPipeline de l'Étape 3."""
    t0 = time.perf_counter()
    pipeline = TransformationPipeline(
        input_path=Path(raw_json_path),
        output_dir=Path(processed_dir),
        config=TransformConfig(
            min_text_words=min_text_words,
            only_multimodal=only_multimodal,
        ),
    )
    result = pipeline.run()
    duration_s = round(time.perf_counter() - t0, 3)
    return {
        "transformed_json_path": str(result.json_path),
        "transformed_csv_path": str(result.csv_path),
        "reproducibility_hash": result.reproducibility_hash,
        "total_lus": result.report.total_lus,
        "total_transformes": result.report.total_transformes,
        "multimodaux_complets": result.report.multimodaux_complets,
        "duration_s": duration_s,
    }


def run_quality_gate_task(
    *,
    transform_meta: Mapping[str, Any],
    min_records: int = 1,
    min_multimodal_ratio: float = 0.0,
) -> dict[str, Any]:
    """Tâche 3 (Quality Gate) : bloque le chargement DB si les seuils qualité ne sont pas atteints."""
    t0 = time.perf_counter()
    total = int(transform_meta.get("total_transformes", 0))
    multimodaux = int(transform_meta.get("multimodaux_complets", 0))

    if total < min_records:
        raise QualityGateError(
            f"Échec Quality Gate : {total} enregistrement(s) transformé(s) < seuil minimal ({min_records})."
        )

    ratio = multimodaux / total if total > 0 else 0.0
    if ratio < min_multimodal_ratio:
        raise QualityGateError(
            f"Échec Quality Gate : taux multimodal {ratio:.2%} < seuil minimal ({min_multimodal_ratio:.2%})."
        )

    duration_s = round(time.perf_counter() - t0, 3)
    logger.info(
        "Quality Gate validée : %d enregistrement(s), taux multimodal %.2f%%",
        total,
        ratio * 100,
    )
    return {
        "status": "passed",
        "total_transformes": total,
        "taux_multimodal": round(ratio, 4),
        "duration_s": duration_s,
    }


def _record_from_dict(item: Mapping[str, Any]) -> TransformedRecord:
    return TransformedRecord(
        id_publication=str(item["id_publication"]),
        empreinte_contenu=str(item["empreinte_contenu"]),
        source=str(item["source"]),
        type_source=str(item["type_source"]),
        domaine_source=str(item["domaine_source"]),
        url_article=str(item["url_article"]),
        auteur_hash=str(item["auteur_hash"]) if item.get("auteur_hash") else None,
        date_extraction=str(item["date_extraction"]) if item.get("date_extraction") else None,
        titre=str(item["titre"]),
        contenu=str(item["contenu"]),
        texte_complet=str(item["texte_complet"]),
        langue=str(item["langue"]),
        nb_mots_titre=int(item["nb_mots_titre"]),
        nb_mots_texte=int(item["nb_mots_texte"]),
        longueur_texte=int(item["longueur_texte"]),
        date_publication=str(item["date_publication"]) if item.get("date_publication") else None,
        annee_publication=int(item["annee_publication"])
        if item.get("annee_publication") is not None
        else None,
        mois_publication=int(item["mois_publication"])
        if item.get("mois_publication") is not None
        else None,
        image_url=str(item["image_url"]) if item.get("image_url") else None,
        image_format=str(item["image_format"]) if item.get("image_format") else None,
        image_accessible=bool(item["image_accessible"]),
        image_locale=str(item["image_locale"]) if item.get("image_locale") else None,
        nb_images_total=int(item["nb_images_total"]),
        nb_images_valides=int(item["nb_images_valides"]),
        association_texte_image_valide=bool(item["association_texte_image_valide"]),
        statut_modalite=str(item["statut_modalite"]),
        label_brut=str(item["label_brut"]) if item.get("label_brut") else None,
        label_normalise=str(item["label_normalise"]),
    )


def run_load_task(
    *,
    transformed_json_path: str,
    run_id: str,
    loader: PostgresMultimodalLoader | None = None,
    task_durations: dict[str, float] | None = None,
) -> dict[str, Any]:
    """Tâche 4 (Load) : charge les données transformées et chiffrées dans PostgreSQL 18."""
    t0 = time.perf_counter()
    payload = json.loads(Path(transformed_json_path).read_text(encoding="utf-8"))
    raw_records = payload.get("records", [])
    records = [_record_from_dict(item) for item in raw_records if isinstance(item, Mapping)]
    repro_hash = str(payload.get("reproducibility_hash", ""))

    report_dict = payload.get("report", {})
    report = TransformReport(
        total_lus=int(report_dict.get("total_lus", len(records))),
        total_transformes=int(report_dict.get("total_transformes", len(records))),
        doublons_ignores=int(report_dict.get("doublons_ignores", 0)),
        rejets_erreurs=int(report_dict.get("rejets_erreurs", 0)),
        filtres_non_multimodaux=int(report_dict.get("filtres_non_multimodaux", 0)),
        multimodaux_complets=int(report_dict.get("multimodaux_complets", 0)),
        texte_seul=int(report_dict.get("texte_seul", 0)),
        image_seule=int(report_dict.get("image_seule", 0)),
        incomplets=int(report_dict.get("incomplets", 0)),
        repartition_labels={
            str(k): int(v) for k, v in (report_dict.get("repartition_labels") or {}).items()
        },
    )

    active_loader = loader or PostgresMultimodalLoader(
        config=DatabaseConfig.from_env(),
        encryptor=FieldEncryptor(),
    )
    durations = dict(task_durations or {})
    loaded = active_loader.load_records(
        records,
        report=report,
        reproducibility_hash=repro_hash,
        run_id=run_id,
        task_durations=durations or None,
    )
    load_s = round(time.perf_counter() - t0, 3)
    return {
        "loaded_records": loaded,
        "reproducibility_hash": repro_hash,
        "duration_s": load_s,
    }
