"""Tests unitaires et d'intégration hors-ligne pour les KPI, alertes, lecteur lecture seule et dashboard."""

from __future__ import annotations

import ast
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

from data_extractor.domain.kpi import (
    KpiThresholds,
    RunMetrics,
    compute_kpi_summary,
    estimate_monthly_cost_eur,
)
from data_extractor.infrastructure.db_loader import DatabaseConfig
from data_extractor.infrastructure.kpi_reader import (
    load_metrics_from_local_files,
    load_metrics_from_postgres,
)


def _make_run(
    *,
    run_id: str = "run_20261213",
    hours_ago: float = 2.0,
    total_lus: int = 20,
    total_transformes: int = 19,
    multimodaux_complets: int = 17,
    rejets_erreurs: int = 1,
    doublons_ignores: int = 0,
    extract_s: float = 12.0,
    transform_s: float = 1.5,
    quality_s: float = 0.2,
    load_s: float = 0.8,
    storage_bytes: int = 64_000,
    api_calls: int = 1,
    repro_hash: str = "a" * 64,
) -> RunMetrics:
    now = datetime(2026, 12, 13, 22, 0, tzinfo=timezone.utc)
    executed = (now - timedelta(hours=hours_ago)).isoformat()
    return RunMetrics(
        run_id=run_id,
        executed_at=executed,
        total_lus=total_lus,
        total_transformes=total_transformes,
        multimodaux_complets=multimodaux_complets,
        texte_seul=max(0, total_transformes - multimodaux_complets),
        image_seule=0,
        incomplets=0,
        rejets_erreurs=rejets_erreurs,
        doublons_ignores=doublons_ignores,
        extract_s=extract_s,
        transform_s=transform_s,
        quality_s=quality_s,
        load_s=load_s,
        storage_bytes=storage_bytes,
        api_calls=api_calls,
        reproducibility_hash=repro_hash,
        repartition_labels={"desinformation": 9, "fiable": 10},
        repartition_sources={"rss_les_decodeurs": 10, "fakeddit_dataset": 9},
    )


class TestKpiEngine:
    """Vérifie le calcul des 3 axes KPI (Précision, Rapidité, Coût) et les seuils d'alerte."""

    def test_healthy_run_produces_ok_global_status_and_accurate_metrics(self) -> None:
        now = datetime(2026, 12, 13, 22, 0, tzinfo=timezone.utc)
        run = _make_run(hours_ago=2.0, total_lus=20, total_transformes=19, multimodaux_complets=17)

        summary = compute_kpi_summary([run], thresholds=KpiThresholds(), reference_now=now)

        assert summary.global_status == "OK"
        assert summary.taux_donnees_valides_pct == 95.0
        assert round(summary.taux_multimodal_pct, 2) == 89.47
        assert summary.taux_erreurs_pct == 5.0
        assert round(summary.duree_moyenne_totale_s, 2) == 14.5
        assert summary.debit_items_par_seconde > 1.0
        assert summary.fraicheur_heures == 2.0
        assert summary.quota_api_utilise_pct == 0.5
        assert summary.cout_mensuel_local_eur == 0.0
        assert all(alert.level == "OK" for alert in summary.alerts)

    def test_degraded_metrics_trigger_warning_and_critical_alerts(self) -> None:
        now = datetime(2026, 12, 13, 22, 0, tzinfo=timezone.utc)
        bad_run = _make_run(
            hours_ago=40.0,  # > 36h -> CRITICAL fraîcheur
            total_lus=20,
            total_transformes=10,  # 50% -> CRITICAL données valides
            multimodaux_complets=5,  # 50% -> CRITICAL multimodal
            rejets_erreurs=8,  # 40% -> CRITICAL erreurs
            extract_s=200.0,  # > 180s -> CRITICAL durée
            api_calls=190,  # 95% de 200 -> CRITICAL quota
        )

        summary = compute_kpi_summary([bad_run], thresholds=KpiThresholds(), reference_now=now)

        assert summary.global_status == "CRITICAL"
        levels = {a.kpi_name: a.level for a in summary.alerts}
        assert levels["Taux de données valides"] == "CRITICAL"
        assert levels["Association texte-image"] == "CRITICAL"
        assert levels["Fraîcheur des données"] == "CRITICAL"
        assert levels["Quota API NewsData.io"] == "CRITICAL"

    def test_empty_runs_produces_warning_without_crashing(self) -> None:
        summary = compute_kpi_summary([])
        assert summary.nb_executions == 0
        assert summary.global_status == "WARNING"

    def test_estimate_monthly_cost_eur_is_transparent_and_non_negative(self) -> None:
        local_eur, cloud_eur = estimate_monthly_cost_eur(
            runs_per_month=30,
            avg_storage_mb=25.0,
            api_calls_per_run=1,
        )
        assert local_eur == 0.0
        assert 0.0 < cloud_eur < 5.0


class TestKpiReaders:
    """Vérifie la lecture locale des runs Airflow et la lecture PostgreSQL ml_reader sécurisée."""

    def test_load_metrics_from_local_files_reads_airflow_runs_and_processed(
        self, tmp_path: Path
    ) -> None:
        run_dir = tmp_path / "airflow_runs" / "20261213"
        (run_dir / "raw").mkdir(parents=True)
        (run_dir / "processed").mkdir(parents=True)

        (run_dir / "raw" / "dataset.json").write_text(
            json.dumps(
                {
                    "generated_at": "2026-12-13T21:00:00+00:00",
                    "sources_summary": [
                        {"source": "rss_les_decodeurs", "fetched": 10},
                        {"source": "newsdata_api", "fetched": 10},
                    ],
                }
            ),
            encoding="utf-8",
        )
        (run_dir / "processed" / "dataset_transformed.json").write_text(
            json.dumps(
                {
                    "generated_at": "2026-12-13T21:00:12+00:00",
                    "reproducibility_hash": "b" * 64,
                    "report": {
                        "total_lus": 20,
                        "total_transformes": 20,
                        "doublons_ignores": 0,
                        "rejets_erreurs": 0,
                        "multimodaux_complets": 19,
                        "texte_seul": 1,
                        "image_seule": 0,
                        "incomplets": 0,
                        "repartition_labels": {"verifie_factcheck": 10, "non_labellise": 10},
                        "task_durations": {
                            "extract_s": 9.5,
                            "transform_s": 1.2,
                            "quality_s": 0.1,
                            "load_s": 0.6,
                        },
                    },
                    "records": [
                        {"source": "rss_les_decodeurs"},
                        {"source": "newsdata_api"},
                    ],
                }
            ),
            encoding="utf-8",
        )

        runs = load_metrics_from_local_files(tmp_path)
        assert len(runs) == 1
        assert runs[0].run_id == "airflow_20261213"
        assert runs[0].total_transformes == 20
        assert runs[0].multimodaux_complets == 19
        assert runs[0].extract_s == 9.5
        assert runs[0].api_calls == 1
        assert runs[0].storage_bytes > 0

    def test_load_metrics_from_postgres_reads_only_non_sensitive_columns(self) -> None:
        executed_sql: list[str] = []

        cursor = MagicMock()
        cursor.execute.side_effect = lambda sql, params=(): executed_sql.append(str(sql))
        cursor.fetchall.side_effect = [
            # 1ère requête : executions_etl
            [
                (
                    "manual__20261213",
                    "c" * 64,
                    20,
                    20,
                    18,
                    {
                        "rejets_erreurs": 0,
                        "doublons_ignores": 0,
                        "texte_seul": 2,
                        "image_seule": 0,
                        "incomplets": 0,
                        "repartition_labels": {"desinformation": 10, "fiable": 10},
                        "task_durations": {
                            "extract_s": 8.0,
                            "transform_s": 1.0,
                            "quality_s": 0.1,
                            "load_s": 0.5,
                        },
                    },
                    datetime(2026, 12, 13, 21, 0, tzinfo=timezone.utc),
                )
            ],
            # 2ème requête : agrégation publications par source
            [("rss_les_decodeurs", 10), ("fakeddit_dataset", 10)],
        ]
        cursor.fetchone.return_value = (12_582_912,)  # ~12 Mo via pg_database_size()
        cursor.__enter__.return_value = cursor
        cursor.__exit__.return_value = False

        conn = MagicMock()
        conn.cursor.return_value = cursor
        conn.__enter__.return_value = conn
        conn.__exit__.return_value = False

        cfg = DatabaseConfig(
            host="127.0.0.1",
            port=5433,
            dbname="multimodal_warehouse",
            user="ml_reader",
            password="test_readonly_pwd",
            sslmode="prefer",
        )
        runs = load_metrics_from_postgres(cfg, connect_fn=lambda **_: conn)

        assert len(runs) == 1
        assert runs[0].run_id == "manual__20261213"
        assert runs[0].repartition_sources == {"rss_les_decodeurs": 10, "fakeddit_dataset": 10}
        assert runs[0].storage_bytes == 12_582_912
        assert any("pg_database_size" in sql for sql in executed_sql)
        # Vérifie que le dashboard ne lit JAMAIS les colonnes sensibles chiffrées
        for sql in executed_sql:
            assert "url_article_enc" not in sql
            assert "auteur_hash_enc" not in sql


class TestDashboardSyntax:
    """Vérifie que le script Streamlit dashboard/app.py est syntaxiquement sain et modulaire."""

    def test_streamlit_dashboard_file_exists_and_parses_cleanly(self) -> None:
        app_path = Path("dashboard/app.py")
        assert app_path.is_file(), "Le fichier dashboard/app.py doit exister."
        source = app_path.read_text(encoding="utf-8")
        ast.parse(source)
        assert "streamlit" in source
        assert "plotly" in source
        assert "compute_kpi_summary" in source
