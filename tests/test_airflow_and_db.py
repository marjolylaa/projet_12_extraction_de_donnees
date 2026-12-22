"""Tests unitaires et d'intégration hors-ligne pour le chiffrement, PostgreSQL et le DAG Airflow."""

from __future__ import annotations

import ast
import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from cryptography.fernet import Fernet

from data_extractor.application.etl_tasks import (
    QualityGateError,
    run_load_task,
    run_quality_gate_task,
    run_transform_task,
)
from data_extractor.domain.transform_models import TransformedRecord, TransformReport
from data_extractor.infrastructure.crypto import CryptoError, FieldEncryptor
from data_extractor.infrastructure.db_loader import DatabaseConfig, PostgresMultimodalLoader
from data_extractor.infrastructure.extractors.base import ConfigurationError


def _sample_transformed_record() -> TransformedRecord:
    return TransformedRecord(
        id_publication="pub_001",
        empreinte_contenu="a" * 64,
        source="fakeddit_dataset",
        type_source="dataset_tsv",
        domaine_source="reddit.com",
        url_article="https://www.reddit.com/comments/abc123",
        auteur_hash="sha256_hashed_author_xyz",
        date_extraction="2026-12-13T18:00:00+00:00",
        titre="Sample viral claim",
        contenu="sample viral claim",
        texte_complet="Sample viral claim. sample viral claim",
        langue="en",
        nb_mots_titre=3,
        nb_mots_texte=3,
        longueur_texte=38,
        date_publication="2019-03-29T15:43:20+00:00",
        annee_publication=2019,
        mois_publication=3,
        image_url="https://i.redd.it/sample.jpg",
        image_format="jpeg",
        image_accessible=True,
        image_locale=None,
        nb_images_total=1,
        nb_images_valides=1,
        association_texte_image_valide=True,
        statut_modalite="multimodal_complet",
        label_brut="fakeddit_fake:manipulated_content",
        label_normalise="desinformation",
    )


class TestFieldEncryptor:
    """Vérifie le chiffrement applicatif authentifié (Fernet) des données sensibles."""

    def test_encrypt_decrypt_roundtrip(self) -> None:
        key = Fernet.generate_key().decode("ascii")
        encryptor = FieldEncryptor(key=key)

        plaintext = "https://www.reddit.com/comments/abc123"
        token = encryptor.encrypt(plaintext)

        assert token is not None
        assert token != plaintext
        assert token.startswith("gAAAAA")
        assert encryptor.decrypt(token) == plaintext
        assert encryptor.encrypt(None) is None
        assert encryptor.encrypt("") is None
        assert encryptor.decrypt(None) is None

    def test_missing_or_invalid_key_raises_configuration_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("DATA_ENCRYPTION_KEY", raising=False)
        with pytest.raises(ConfigurationError):
            FieldEncryptor()

        with pytest.raises(ConfigurationError):
            FieldEncryptor(key="not-a-valid-fernet-key")

    def test_tampered_ciphertext_raises_crypto_error(self) -> None:
        key = Fernet.generate_key().decode("ascii")
        encryptor = FieldEncryptor(key=key)
        with pytest.raises(CryptoError):
            encryptor.decrypt("gAAAAABcorrupted_token_value")


class TestDatabaseConfigAndLoader:
    """Vérifie le chargement PostgreSQL paramétré, le chiffrement avant insertion et la sécurité."""

    def test_database_config_from_env_validates_required_vars_and_sslmode(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("DB_PASSWORD", raising=False)
        monkeypatch.setenv("DB_USER", "etl_writer")
        with pytest.raises(ConfigurationError):
            DatabaseConfig.from_env()

        monkeypatch.setenv("DB_PASSWORD", "test_writer_pass")
        monkeypatch.setenv("DB_SSLMODE", "invalid_mode")
        with pytest.raises(ConfigurationError):
            DatabaseConfig.from_env()

        monkeypatch.setenv("DB_SSLMODE", "require")
        monkeypatch.setenv("DB_PORT", "5433")
        cfg = DatabaseConfig.from_env()
        assert cfg.user == "etl_writer"
        assert cfg.port == 5433
        assert cfg.sslmode == "require"

    def test_load_records_uses_parameterized_sql_and_encrypts_sensitive_fields(self) -> None:
        key = Fernet.generate_key().decode("ascii")
        encryptor = FieldEncryptor(key=key)

        # Mock d'une connexion psycopg v3 (context managers connection + transaction + cursor)
        executed_calls: list[tuple[str, tuple[object, ...]]] = []
        cursor = MagicMock()
        cursor.execute.side_effect = lambda sql, params=(): executed_calls.append(
            (str(sql), tuple(params))
        )
        cursor.__enter__.return_value = cursor
        cursor.__exit__.return_value = False

        tx = MagicMock()
        tx.__enter__.return_value = tx
        tx.__exit__.return_value = False

        conn = MagicMock()
        conn.cursor.return_value = cursor
        conn.transaction.return_value = tx
        conn.__enter__.return_value = conn
        conn.__exit__.return_value = False

        cfg = DatabaseConfig(
            host="127.0.0.1",
            port=5433,
            dbname="multimodal_warehouse",
            user="etl_writer",
            password="unit_test_password",
            sslmode="prefer",
        )
        loader = PostgresMultimodalLoader(
            config=cfg,
            encryptor=encryptor,
            connect_fn=lambda **_: conn,
        )

        rec = _sample_transformed_record()
        report = TransformReport(total_lus=1, total_transformes=1, multimodaux_complets=1)
        loaded = loader.load_records([rec], report=report, reproducibility_hash="h" * 64, run_id="run_1")

        assert loaded == 1
        # Doit avoir exécuté : 1 upsert sources_media + 1 upsert publications + 1 insert executions_etl
        assert len(executed_calls) == 3

        # Vérifie que les requêtes utilisent bien des placeholders %s (aucune interpolation en clair)
        for sql, _ in executed_calls:
            assert "%s" in sql
            assert "abc123" not in sql
            assert "sha256_hashed_author_xyz" not in sql

        # Vérifie que url_article et auteur_hash sont chiffrés (Fernet) dans les paramètres envoyés à publications
        pub_sql, pub_params = executed_calls[1]
        assert "ON CONFLICT (id_publication) DO UPDATE" in pub_sql
        assert "https://www.reddit.com/comments/abc123" not in pub_params
        assert "sha256_hashed_author_xyz" not in pub_params
        encrypted_tokens = [p for p in pub_params if isinstance(p, str) and p.startswith("gAAAAA")]
        assert len(encrypted_tokens) == 2
        assert {encryptor.decrypt(t) for t in encrypted_tokens} == {
            "https://www.reddit.com/comments/abc123",
            "sha256_hashed_author_xyz",
        }

        # Vérifie que la durée réelle load_s est bien persistée dans executions_etl.rapport_json
        audit_sql, audit_params = executed_calls[2]
        assert "INSERT INTO executions_etl" in audit_sql
        rapport_payload = json.loads(str(audit_params[5]))
        assert "task_durations" in rapport_payload
        assert "load_s" in rapport_payload["task_durations"]
        assert float(rapport_payload["task_durations"]["load_s"]) >= 0.0


class TestEtlTasksAndDagStructure:
    """Vérifie les tâches modulaires Airflow hors-ligne et la structure syntaxique du DAG."""

    def test_transform_quality_gate_and_load_tasks_flow(self, tmp_path: Path) -> None:
        raw_json = tmp_path / "raw" / "dataset.json"
        raw_json.parent.mkdir(parents=True, exist_ok=True)
        raw_json.write_text(
            json.dumps(
                {
                    "schema_version": "1.0",
                    "total_records": 1,
                    "records": [
                        {
                            "record_id": "rec_001",
                            "source": "fakeddit_dataset",
                            "source_type": "dataset_tsv",
                            "title": "Verified news story with photo",
                            "text": "Verified news story with photo",
                            "url": "https://www.reddit.com/comments/xyz",
                            "published_at": "2019-03-29T15:43:20+00:00",
                            "language": "en",
                            "author_hash": "hash_author_1",
                            "label": "fakeddit_real:true",
                            "extracted_at": "2026-12-13T18:00:00+00:00",
                            "images": [
                                {
                                    "url": "https://i.redd.it/ok.jpg",
                                    "accessible": True,
                                    "content_type": "image/jpeg",
                                }
                            ],
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )

        # Étape Transform
        t_out = run_transform_task(
            raw_json_path=str(raw_json),
            processed_dir=str(tmp_path / "processed"),
            min_text_words=3,
            only_multimodal=True,
        )
        assert Path(t_out["transformed_json_path"]).is_file()
        assert t_out["total_transformes"] == 1
        assert t_out["multimodaux_complets"] == 1

        # Étape Quality Gate : passe sur 1 enregistrement valide, échoue sur 0
        gate_out = run_quality_gate_task(transform_meta=t_out, min_records=1)
        assert gate_out["status"] == "passed"

        with pytest.raises(QualityGateError):
            run_quality_gate_task(
                transform_meta={**t_out, "total_transformes": 0},
                min_records=1,
            )

        # Étape Load avec loader mocké
        mock_loader = MagicMock(spec=PostgresMultimodalLoader)
        mock_loader.load_records.return_value = 1

        load_out = run_load_task(
            transformed_json_path=t_out["transformed_json_path"],
            run_id="manual__test_run",
            loader=mock_loader,
        )
        assert load_out["loaded_records"] == 1
        mock_loader.load_records.assert_called_once()

    def test_airflow_dag_file_is_valid_python_and_contains_expected_tasks(self) -> None:
        dag_path = Path("dags/multimodal_etl_dag.py")
        assert dag_path.is_file(), "Le fichier dags/multimodal_etl_dag.py doit exister."
        source = dag_path.read_text(encoding="utf-8")
        # Vérifie que la syntaxe Python est parfaitement valide
        ast.parse(source)
        # Vérifie la présence des 4 tâches PythonOperator et de leur chaînage
        for expected in (
            "PythonOperator",
            "extract_multimodal_data",
            "transform_and_validate_data",
            "quality_gate_check",
            "load_to_postgres_db",
            "extract_task >> transform_task >> quality_gate_task >> load_task",
        ):
            assert expected in source
