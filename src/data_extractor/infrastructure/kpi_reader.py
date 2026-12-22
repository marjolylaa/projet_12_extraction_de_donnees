"""Lecteurs de métriques KPI (fichiers locaux & PostgreSQL 18 en lecture seule ml_reader)."""

from __future__ import annotations

import json
import logging
from collections import Counter
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg

from data_extractor.domain.kpi import RunMetrics
from data_extractor.infrastructure.db_loader import DatabaseConfig

logger = logging.getLogger("data_extractor.kpi_reader")

# Requêtes strictement lecture seule (rôle ml_reader) — zéro lecture des colonnes sensibles *_enc
_SELECT_EXECUTIONS_SQL = """
SELECT
    run_id,
    reproducibility_hash,
    total_lus,
    total_transformes,
    multimodaux_complets,
    rapport_json,
    executed_at
FROM executions_etl
ORDER BY executed_at ASC
LIMIT %s;
"""

_SELECT_SOURCES_COUNT_SQL = """
SELECT nom_source, COUNT(*) AS nb_publications
FROM publications
GROUP BY nom_source
ORDER BY nom_source ASC;
"""

_SELECT_DB_SIZE_SQL = "SELECT pg_database_size(current_database());"


def _dir_size_bytes(directory: Path) -> int:
    if not directory.exists():
        return 0
    return sum(p.stat().st_size for p in directory.rglob("*") if p.is_file())


def _parse_iso(raw: str | None) -> datetime | None:
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _build_run_from_processed_json(
    *,
    run_id: str,
    processed_json: Path,
    raw_json: Path | None,
    storage_root: Path,
) -> RunMetrics | None:
    if not processed_json.is_file():
        return None
    try:
        payload = json.loads(processed_json.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None

    report = payload.get("report", {}) if isinstance(payload, dict) else {}
    records = payload.get("records", []) if isinstance(payload, dict) else []
    durations = report.get("task_durations", {}) if isinstance(report, dict) else {}

    executed_at = str(payload.get("generated_at") or "")
    extract_s = float(durations.get("extract_s", 0.0))
    transform_s = float(durations.get("transform_s", 0.0))
    quality_s = float(durations.get("quality_s", 0.0))
    load_s = float(durations.get("load_s", 0.0))

    # Estimation rétrocompatible de la durée de transformation si task_durations absent
    api_calls = 0
    if raw_json is not None and raw_json.is_file():
        try:
            raw_payload = json.loads(raw_json.read_text(encoding="utf-8"))
            raw_summaries = raw_payload.get("sources_summary", [])
            if any(
                isinstance(s, dict) and s.get("source") == "newsdata_api"
                for s in raw_summaries
            ):
                api_calls = 1
            if transform_s == 0.0:
                t_raw = _parse_iso(raw_payload.get("generated_at"))
                t_proc = _parse_iso(executed_at)
                if t_raw is not None and t_proc is not None and t_proc >= t_raw:
                    transform_s = round((t_proc - t_raw).total_seconds(), 2)
        except (OSError, ValueError):
            pass

    source_counts = Counter(
        str(rec.get("source", "inconnu")) for rec in records if isinstance(rec, dict)
    )
    label_counts = {
        str(k): int(v) for k, v in (report.get("repartition_labels") or {}).items()
    }

    return RunMetrics(
        run_id=run_id,
        executed_at=executed_at,
        total_lus=int(report.get("total_lus", len(records))),
        total_transformes=int(report.get("total_transformes", len(records))),
        multimodaux_complets=int(report.get("multimodaux_complets", 0)),
        texte_seul=int(report.get("texte_seul", 0)),
        image_seule=int(report.get("image_seule", 0)),
        incomplets=int(report.get("incomplets", 0)),
        rejets_erreurs=int(report.get("rejets_erreurs", 0)),
        doublons_ignores=int(report.get("doublons_ignores", 0)),
        extract_s=extract_s,
        transform_s=transform_s,
        quality_s=quality_s,
        load_s=load_s,
        storage_bytes=_dir_size_bytes(storage_root),
        api_calls=api_calls,
        reproducibility_hash=str(payload.get("reproducibility_hash", "")),
        repartition_labels=label_counts,
        repartition_sources=dict(sorted(source_counts.items())),
    )


def load_metrics_from_local_files(data_dir: Path = Path("data")) -> list[RunMetrics]:
    """Charge l'historique KPI depuis data/airflow_runs/<run>/ et data/processed/."""
    runs: list[RunMetrics] = []

    airflow_runs_dir = data_dir / "airflow_runs"
    if airflow_runs_dir.is_dir():
        for run_subdir in sorted(p for p in airflow_runs_dir.iterdir() if p.is_dir()):
            metric = _build_run_from_processed_json(
                run_id=f"airflow_{run_subdir.name}",
                processed_json=run_subdir / "processed" / "dataset_transformed.json",
                raw_json=run_subdir / "raw" / "dataset.json",
                storage_root=run_subdir,
            )
            if metric is not None:
                runs.append(metric)

    # Ajoute aussi un éventuel run CLI manuel data/processed/dataset_transformed.json
    cli_processed = data_dir / "processed" / "dataset_transformed.json"
    if cli_processed.is_file():
        cli_metric = _build_run_from_processed_json(
            run_id="cli_manual",
            processed_json=cli_processed,
            raw_json=data_dir / "output" / "dataset.json",
            storage_root=data_dir / "processed",
        )
        if cli_metric is not None:
            runs.append(cli_metric)

    runs.sort(key=lambda r: r.executed_at)
    return runs


def load_metrics_from_postgres(
    config: DatabaseConfig,
    *,
    limit: int = 50,
    connect_fn: Callable[..., Any] = psycopg.connect,
) -> list[RunMetrics]:
    """Charge l'historique KPI depuis PostgreSQL 18 avec le rôle lecture seule (ml_reader)."""
    runs: list[RunMetrics] = []
    with connect_fn(
        host=config.host,
        port=config.port,
        dbname=config.dbname,
        user=config.user,
        password=config.password,
        sslmode=config.sslmode,
        connect_timeout=5,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(_SELECT_EXECUTIONS_SQL, (max(1, min(limit, 500)),))
            exec_rows = cur.fetchall()

            cur.execute(_SELECT_SOURCES_COUNT_SQL)
            source_rows = cur.fetchall()
            sources_map = {str(src): int(cnt) for src, cnt in source_rows}

            cur.execute(_SELECT_DB_SIZE_SQL)
            size_row = cur.fetchone()
            db_size_bytes = int(size_row[0]) if size_row and size_row[0] is not None else 0

    total_rows = len(exec_rows)
    for idx, row in enumerate(exec_rows):
        run_id, repro_hash, total_lus, total_trans, multimodaux, rapport_raw, executed_at = row
        rapport = rapport_raw if isinstance(rapport_raw, dict) else {}
        durations = rapport.get("task_durations", {}) if isinstance(rapport, dict) else {}
        labels = {
            str(k): int(v) for k, v in (rapport.get("repartition_labels") or {}).items()
        }
        exec_iso = (
            executed_at.astimezone(timezone.utc).isoformat()
            if isinstance(executed_at, datetime)
            else str(executed_at)
        )
        runs.append(
            RunMetrics(
                run_id=str(run_id),
                executed_at=exec_iso,
                total_lus=int(total_lus),
                total_transformes=int(total_trans),
                multimodaux_complets=int(multimodaux),
                texte_seul=int(rapport.get("texte_seul", 0)),
                image_seule=int(rapport.get("image_seule", 0)),
                incomplets=int(rapport.get("incomplets", 0)),
                rejets_erreurs=int(rapport.get("rejets_erreurs", 0)),
                doublons_ignores=int(rapport.get("doublons_ignores", 0)),
                extract_s=float(durations.get("extract_s", 0.0)),
                transform_s=float(durations.get("transform_s", 0.0)),
                quality_s=float(durations.get("quality_s", 0.0)),
                load_s=float(durations.get("load_s", 0.0)),
                storage_bytes=db_size_bytes if idx == total_rows - 1 else 0,
                api_calls=1 if "newsdata_api" in sources_map else 0,
                reproducibility_hash=str(repro_hash),
                repartition_labels=labels,
                repartition_sources=sources_map,
            )
        )

    return runs
