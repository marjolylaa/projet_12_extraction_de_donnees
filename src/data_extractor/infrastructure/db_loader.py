"""Chargeur PostgreSQL sécurisé : requêtes 100 % paramétrées, RBAC moindre privilège, chiffrement."""

from __future__ import annotations

import json
import logging
import os
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

import psycopg

from data_extractor.domain.exceptions import ConfigurationError
from data_extractor.domain.transform_models import TransformedRecord, TransformReport
from data_extractor.infrastructure.crypto import FieldEncryptor

logger = logging.getLogger("data_extractor.db_loader")

ALLOWED_SSL_MODES: frozenset[str] = frozenset(
    {"disable", "allow", "prefer", "require", "verify-ca", "verify-full"}
)

_UPSERT_SOURCE_SQL = """
INSERT INTO sources_media (nom_source, type_source, domaine_source)
VALUES (%s, %s, %s)
ON CONFLICT (nom_source) DO UPDATE
SET type_source = EXCLUDED.type_source,
    domaine_source = EXCLUDED.domaine_source;
"""

_UPSERT_PUBLICATION_SQL = """
INSERT INTO publications (
    id_publication,
    empreinte_contenu,
    nom_source,
    url_article_enc,
    auteur_hash_enc,
    date_extraction,
    titre,
    contenu,
    texte_complet,
    langue,
    nb_mots_titre,
    nb_mots_texte,
    longueur_texte,
    date_publication,
    annee_publication,
    mois_publication,
    image_url,
    image_format,
    image_accessible,
    image_locale,
    nb_images_total,
    nb_images_valides,
    association_texte_image_valide,
    statut_modalite,
    label_brut,
    label_normalise
)
VALUES (
    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
    %s, %s, %s, %s, %s, %s
)
ON CONFLICT (id_publication) DO UPDATE
SET empreinte_contenu = EXCLUDED.empreinte_contenu,
    titre = EXCLUDED.titre,
    contenu = EXCLUDED.contenu,
    texte_complet = EXCLUDED.texte_complet,
    image_url = EXCLUDED.image_url,
    image_format = EXCLUDED.image_format,
    image_accessible = EXCLUDED.image_accessible,
    image_locale = EXCLUDED.image_locale,
    association_texte_image_valide = EXCLUDED.association_texte_image_valide,
    statut_modalite = EXCLUDED.statut_modalite,
    label_brut = EXCLUDED.label_brut,
    label_normalise = EXCLUDED.label_normalise,
    updated_at = NOW();
"""

_INSERT_EXECUTION_AUDIT_SQL = """
INSERT INTO executions_etl (
    run_id,
    reproducibility_hash,
    total_lus,
    total_transformes,
    multimodaux_complets,
    rapport_json
)
VALUES (%s, %s, %s, %s, %s, %s::jsonb);
"""


@dataclass(frozen=True, slots=True)
class DatabaseConfig:
    """Paramètres de connexion PostgreSQL chargés dynamiquement depuis l'environnement."""

    host: str
    port: int
    dbname: str
    user: str
    password: str
    sslmode: str = "prefer"

    @classmethod
    def from_env(cls) -> DatabaseConfig:
        """Construit et valide la configuration PostgreSQL depuis os.environ."""
        host = os.environ.get("DB_HOST", "postgres_warehouse").strip()
        dbname = os.environ.get("DB_NAME", "multimodal_warehouse").strip()
        user = os.environ.get("DB_USER", "").strip()
        password = os.environ.get("DB_PASSWORD", "").strip()
        sslmode = os.environ.get("DB_SSLMODE", "prefer").strip().lower()
        raw_port = os.environ.get("DB_PORT", "5432").strip()

        if not host or not dbname or not user or not password:
            raise ConfigurationError(
                "Variables PostgreSQL incomplètes (DB_HOST, DB_NAME, DB_USER, DB_PASSWORD requis)."
            )
        if sslmode not in ALLOWED_SSL_MODES:
            raise ConfigurationError(f"Mode SSL PostgreSQL non autorisé : {sslmode!r}")
        try:
            port = int(raw_port)
            if not 1 <= port <= 65535:
                raise ValueError("port hors plage")
        except ValueError as exc:
            raise ConfigurationError(f"Port PostgreSQL invalide : {raw_port!r}") from exc

        return cls(
            host=host,
            port=port,
            dbname=dbname,
            user=user,
            password=password,
            sslmode=sslmode,
        )


class PostgresMultimodalLoader:
    """Charge de façon transactionnelle et idempotente les enregistrements transformés dans PostgreSQL."""

    def __init__(
        self,
        *,
        config: DatabaseConfig,
        encryptor: FieldEncryptor,
        connect_fn: Callable[..., Any] = psycopg.connect,
        batch_size: int = 500,
    ) -> None:
        self._config = config
        self._encryptor = encryptor
        self._connect_fn = connect_fn
        self._batch_size = max(1, batch_size)

    def _build_publication_row(self, rec: TransformedRecord) -> tuple[Any, ...]:
        """Construit le tuple de paramètres SQL avec chiffrement Fernet des colonnes sensibles."""
        url_encrypted = self._encryptor.encrypt(rec.url_article)
        author_encrypted = self._encryptor.encrypt(rec.auteur_hash)
        return (
            rec.id_publication,
            rec.empreinte_contenu,
            rec.source,
            url_encrypted,
            author_encrypted,
            rec.date_extraction,
            rec.titre,
            rec.contenu,
            rec.texte_complet,
            rec.langue,
            rec.nb_mots_titre,
            rec.nb_mots_texte,
            rec.longueur_texte,
            rec.date_publication,
            rec.annee_publication,
            rec.mois_publication,
            rec.image_url,
            rec.image_format,
            rec.image_accessible,
            rec.image_locale,
            rec.nb_images_total,
            rec.nb_images_valides,
            rec.association_texte_image_valide,
            rec.statut_modalite,
            rec.label_brut,
            rec.label_normalise,
        )

    @staticmethod
    def _flush_publications_batch(cur: Any, batch: list[tuple[Any, ...]]) -> None:
        if not batch:
            return
        if len(batch) == 1:
            cur.execute(_UPSERT_PUBLICATION_SQL, batch[0])
        else:
            cur.executemany(_UPSERT_PUBLICATION_SQL, batch)
        batch.clear()

    def load_records(
        self,
        records: Sequence[TransformedRecord],
        *,
        report: TransformReport,
        reproducibility_hash: str,
        run_id: str,
        task_durations: dict[str, float] | None = None,
    ) -> int:
        """Insère/met à jour sources, publications (chiffrées, par lots) et audit ETL."""
        t0 = time.perf_counter()
        logger.info(
            "Connexion PostgreSQL (%s:%d/%s, role=%s, sslmode=%s, batch_size=%d)",
            self._config.host,
            self._config.port,
            self._config.dbname,
            self._config.user,
            self._config.sslmode,
            self._batch_size,
        )
        with self._connect_fn(
            host=self._config.host,
            port=self._config.port,
            dbname=self._config.dbname,
            user=self._config.user,
            password=self._config.password,
            sslmode=self._config.sslmode,
            connect_timeout=10,
        ) as conn:
            with conn.transaction():
                with conn.cursor() as cur:
                    seen_sources: set[str] = set()
                    pub_params_batch: list[tuple[Any, ...]] = []

                    for rec in records:
                        if rec.source not in seen_sources:
                            cur.execute(
                                _UPSERT_SOURCE_SQL,
                                (rec.source, rec.type_source, rec.domaine_source),
                            )
                            seen_sources.add(rec.source)

                        pub_params_batch.append(self._build_publication_row(rec))
                        if len(pub_params_batch) >= self._batch_size:
                            self._flush_publications_batch(cur, pub_params_batch)

                    self._flush_publications_batch(cur, pub_params_batch)

                    durations = dict(task_durations or {})
                    durations["load_s"] = round(time.perf_counter() - t0, 3)
                    audit_payload = report.to_dict()
                    audit_payload["task_durations"] = durations

                    cur.execute(
                        _INSERT_EXECUTION_AUDIT_SQL,
                        (
                            run_id,
                            reproducibility_hash,
                            report.total_lus,
                            report.total_transformes,
                            report.multimodaux_complets,
                            json.dumps(audit_payload, ensure_ascii=False),
                        ),
                    )

        logger.info(
            "Chargement PostgreSQL réussi : %d publication(s) upsertée(s) en %.3fs (run_id=%s)",
            len(records),
            durations["load_s"],
            run_id,
        )
        return len(records)
