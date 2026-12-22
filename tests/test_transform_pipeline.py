"""Tests d'intégration hors-ligne pour le pipeline de transformation (lecture, traitement, export, CLI)."""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest

from data_extractor.application.transform_pipeline import TransformationPipeline
from data_extractor.domain.transform_models import TRANSFORMED_CSV_FIELDNAMES, TransformConfig
from data_extractor.infrastructure.logging_config import configure_logging
from data_extractor.infrastructure.transform_io import lire_donnees_brutes
from data_extractor.transform_cli import main as transform_main


def _write_sample_raw_json(path: Path) -> Path:
    payload = {
        "schema_version": "1.0",
        "total_records": 4,
        "records": [
            {
                "record_id": "id_002",
                "source": "rss_les_decodeurs",
                "source_type": "rss_html",
                "title": "Fact-check sur une image détournée",
                "text": "<p>Cette photo ancienne circule hors contexte sur les réseaux sociaux.</p>",
                "url": "https://www.lemonde.fr/les-decodeurs/article/photo.html",
                "published_at": "2026-12-02T09:00:00+00:00",
                "language": "fr",
                "author_hash": "hash_a",
                "label": "fact_check",
                "extracted_at": "2026-12-06T18:00:00+00:00",
                "images": [
                    {
                        "url": "https://img.lemde.fr/photo.jpg",
                        "accessible": True,
                        "content_type": "image/jpeg",
                        "local_path": "data/output/images/id_002_1.jpg",
                    }
                ],
            },
            # Doublon volontaire pour tester la déduplication déterministe
            {
                "record_id": "id_002",
                "source": "rss_les_decodeurs",
                "source_type": "rss_html",
                "title": "Fact-check sur une image détournée",
                "text": "<p>Cette photo ancienne circule hors contexte sur les réseaux sociaux.</p>",
                "url": "https://www.lemonde.fr/les-decodeurs/article/photo.html",
                "published_at": "2026-12-02T09:00:00+00:00",
                "language": "fr",
                "author_hash": "hash_a",
                "label": "fact_check",
                "extracted_at": "2026-12-06T18:00:00+00:00",
                "images": [
                    {
                        "url": "https://img.lemde.fr/photo.jpg",
                        "accessible": True,
                        "content_type": "image/jpeg",
                    }
                ],
            },
            # Article texte seul (image cassée)
            {
                "record_id": "id_001",
                "source": "newsdata_api",
                "source_type": "api_json",
                "title": "=Formule dangereuse en titre",
                "text": "Article d'actualité sans image exploitable mais texte complet.",
                "url": "https://example-news.fr/article-1",
                "published_at": "2026-12-01 12:00:00",
                "language": "french",
                "author_hash": None,
                "label": "unlabeled_news",
                "extracted_at": "2026-12-06T18:05:00+00:00",
                "images": [
                    {
                        "url": "https://example-news.fr/404.jpg",
                        "accessible": False,
                        "content_type": None,
                    }
                ],
            },
            # Enregistrement malformé (URL absente) -> doit être rejeté sans bloquer le pipeline
            {
                "record_id": "id_bad",
                "source": "broken",
                "title": "Sans URL",
                "text": "Invalide",
                "url": "",
            },
        ],
    }
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return path


class TestTransformIO:
    """Vérifie la lecture sécurisée JSON/CSV et le rejet des formats non sûrs."""

    def test_rejette_format_non_autorise_comme_pickle(self, tmp_path: Path) -> None:
        bad_file = tmp_path / "payload.pkl"
        bad_file.write_bytes(b"not-allowed")
        with pytest.raises(ValueError, match="Format d'entrée non autorisé"):
            lire_donnees_brutes(bad_file)

    def test_lit_fichier_csv_brut_etape_2(self, tmp_path: Path) -> None:
        csv_file = tmp_path / "dataset.csv"
        with csv_file.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(
                fh,
                fieldnames=[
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
                    "image_url",
                    "image_accessible",
                    "image_content_type",
                    "image_local_path",
                    "extracted_at",
                ],
            )
            writer.writeheader()
            writer.writerow(
                {
                    "record_id": "csv_001",
                    "source": "rss_afp_factuel",
                    "source_type": "rss_html",
                    "title": "Vérification AFP",
                    "text": "Explication détaillée d'une rumeur visuelle virale.",
                    "url": "https://factuel.afp.com/doc1",
                    "published_at": "2026-12-03T10:00:00+00:00",
                    "language": "fr",
                    "author_hash": "abc",
                    "label": "fact_check",
                    "image_url": "https://cdn.afp.com/img.png",
                    "image_accessible": "True",
                    "image_content_type": "image/png",
                    "image_local_path": "",
                    "extracted_at": "2026-12-06T18:00:00+00:00",
                }
            )

        rows = lire_donnees_brutes(csv_file)
        assert len(rows) == 1
        assert rows[0]["record_id"] == "csv_001"


class TestTransformationPipeline:
    """Vérifie les 3 étapes (lecture -> traitement -> export), la reproductibilité et les logs."""

    def test_pipeline_reproductible_deduplique_trie_et_journalise(self, tmp_path: Path) -> None:
        input_path = _write_sample_raw_json(tmp_path / "raw_dataset.json")
        out_dir_1 = tmp_path / "run1"
        out_dir_2 = tmp_path / "run2"
        log_file = tmp_path / "transform.log"
        configure_logging(level="INFO", log_file=log_file)

        p1 = TransformationPipeline(
            input_path=input_path,
            output_dir=out_dir_1,
            config=TransformConfig(min_text_words=3, only_multimodal=False),
        )
        p2 = TransformationPipeline(
            input_path=input_path,
            output_dir=out_dir_2,
            config=TransformConfig(min_text_words=3, only_multimodal=False),
        )

        res1 = p1.run()
        res2 = p2.run()

        # Reproductibilité stricte : même ordre trié (id_001 puis id_002), même hash, même CSV
        assert [r.id_publication for r in res1.records] == ["id_001", "id_002"]
        assert res1.records == res2.records
        assert res1.reproducibility_hash == res2.reproducibility_hash
        assert res1.csv_path.read_text(encoding="utf-8") == res2.csv_path.read_text(encoding="utf-8")

        # Rapport qualité précis
        assert res1.report.total_lus == 4
        assert res1.report.doublons_ignores == 1
        assert res1.report.rejets_erreurs == 1
        assert res1.report.total_transformes == 2
        assert res1.report.multimodaux_complets == 1
        assert res1.report.texte_seul == 1

        # Vérifie l'anti-injection CSV et le schéma des colonnes
        with res1.csv_path.open("r", encoding="utf-8", newline="") as fh:
            csv_rows = list(csv.DictReader(fh))
        assert tuple(csv_rows[0].keys()) == TRANSFORMED_CSV_FIELDNAMES
        assert csv_rows[0]["titre"] == "'=Formule dangereuse en titre"
        assert csv_rows[1]["association_texte_image_valide"] == "True"

        # Vérifie que le journal contient bien la trace des 3 étapes
        log_text = log_file.read_text(encoding="utf-8")
        assert "Étape 1/3 [Lecture]" in log_text
        assert "Étape 2/3 [Traitement]" in log_text
        assert "Étape 3/3 [Export]" in log_text

    def test_pipeline_filtre_only_multimodal(self, tmp_path: Path) -> None:
        input_path = _write_sample_raw_json(tmp_path / "raw_dataset.json")
        pipeline = TransformationPipeline(
            input_path=input_path,
            output_dir=tmp_path / "out_mm",
            config=TransformConfig(min_text_words=3, only_multimodal=True),
        )
        res = pipeline.run()
        assert len(res.records) == 1
        assert res.records[0].id_publication == "id_002"
        assert res.report.filtres_non_multimodaux == 1


class TestTransformCli:
    """Vérifie la CLI data-transformer et la validation stricte des arguments."""

    def test_cli_execute_bout_en_bout(self, tmp_path: Path) -> None:
        input_path = _write_sample_raw_json(tmp_path / "dataset.json")
        output_dir = tmp_path / "processed"
        log_file = tmp_path / "cli_transform.log"

        exit_code = transform_main(
            [
                "--input",
                str(input_path),
                "--output-dir",
                str(output_dir),
                "--only-multimodal",
                "--log-file",
                str(log_file),
            ]
        )
        assert exit_code == 0
        assert (output_dir / "dataset_transformed.json").exists()
        assert (output_dir / "dataset_transformed.csv").exists()

    def test_cli_retourne_code_2_si_fichier_absent_ou_arg_invalide(self, tmp_path: Path) -> None:
        log_file = tmp_path / "err.log"
        code_missing = transform_main(
            [
                "--input",
                str(tmp_path / "inexistant.json"),
                "--output-dir",
                str(tmp_path / "out"),
                "--log-file",
                str(log_file),
            ]
        )
        assert code_missing == 2

        valid_input = _write_sample_raw_json(tmp_path / "dataset.json")
        code_bad_words = transform_main(
            [
                "--input",
                str(valid_input),
                "--output-dir",
                str(tmp_path / "out"),
                "--min-text-words",
                "0",
                "--log-file",
                str(log_file),
            ]
        )
        assert code_bad_words == 2
