"""Orchestrateur du pipeline de transformation en 3 étapes : lecture -> traitement -> export."""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from data_extractor.domain.transform_models import (
    TransformConfig,
    TransformedRecord,
    TransformReport,
)
from data_extractor.domain.transformers import transforme_enregistrement
from data_extractor.infrastructure.transform_io import (
    exporter_donnees_transformees,
    lire_donnees_brutes,
)

logger = logging.getLogger("data_extractor.transform_pipeline")


@dataclass(frozen=True, slots=True)
class TransformPipelineResult:
    """Résultat complet et traçable d'une exécution de transformation."""

    records: tuple[TransformedRecord, ...]
    report: TransformReport
    json_path: Path
    csv_path: Path
    reproducibility_hash: str


class TransformationPipeline:
    """Pipeline modulaire, reproductible et journalisé (lecture -> traitement -> export)."""

    def __init__(
        self,
        *,
        input_path: Path,
        output_dir: Path,
        config: TransformConfig = TransformConfig(),
    ) -> None:
        self._input_path = input_path
        self._output_dir = output_dir
        self._config = config

    def lecture(self) -> list[dict[str, Any]]:
        """Étape 1/3 : Lecture sécurisée des données brutes issues de l'étape 2."""
        logger.info("Étape 1/3 [Lecture] : chargement depuis %s", self._input_path)
        raw_records = lire_donnees_brutes(self._input_path)
        logger.info("Étape 1/3 [Lecture] terminée : %d enregistrement(s) brut(s)", len(raw_records))
        return raw_records

    def traitement(
        self,
        raw_records: Sequence[Mapping[str, Any]],
    ) -> tuple[tuple[TransformedRecord, ...], TransformReport]:
        """Étape 2/3 : Nettoyage, normalisation, validation multimodale, déduplication et tri."""
        logger.info(
            "Étape 2/3 [Traitement] : démarrage (min_text_words=%d, only_multimodal=%s)",
            self._config.min_text_words,
            self._config.only_multimodal,
        )
        report = TransformReport(total_lus=len(raw_records))
        transformed: list[TransformedRecord] = []
        seen_ids: set[str] = set()
        seen_fingerprints: set[str] = set()

        for index, raw in enumerate(raw_records, start=1):
            try:
                rec = transforme_enregistrement(raw, config=self._config)
            except Exception as exc:
                report.rejets_erreurs += 1
                msg = f"Enregistrement #{index} rejeté ({type(exc).__name__}): {exc}"
                report.erreurs.append(msg)
                logger.warning(msg)
                continue

            if rec.id_publication in seen_ids or rec.empreinte_contenu in seen_fingerprints:
                report.doublons_ignores += 1
                logger.debug("Doublon ignoré : id=%s", rec.id_publication)
                continue

            if self._config.only_multimodal and not rec.association_texte_image_valide:
                report.filtres_non_multimodaux += 1
                logger.debug(
                    "Filtré (non multimodal) : id=%s (statut=%s)",
                    rec.id_publication,
                    rec.statut_modalite,
                )
                continue

            seen_ids.add(rec.id_publication)
            seen_fingerprints.add(rec.empreinte_contenu)
            transformed.append(rec)

            # Compteurs d'audit qualité
            if rec.statut_modalite == "multimodal_complet":
                report.multimodaux_complets += 1
            elif rec.statut_modalite == "texte_seul":
                report.texte_seul += 1
            elif rec.statut_modalite == "image_seule":
                report.image_seule += 1
            else:
                report.incomplets += 1

            report.repartition_labels[rec.label_normalise] = (
                report.repartition_labels.get(rec.label_normalise, 0) + 1
            )

        # Tri déterministe pour garantir la reproductibilité stricte entre exécutions
        transformed.sort(key=lambda item: (item.id_publication, item.empreinte_contenu))
        report.total_transformes = len(transformed)

        logger.info(
            "Étape 2/3 [Traitement] terminée : %d conservés, %d multimodaux complets, "
            "%d doublons ignorés, %d filtrés, %d erreurs",
            report.total_transformes,
            report.multimodaux_complets,
            report.doublons_ignores,
            report.filtres_non_multimodaux,
            report.rejets_erreurs,
        )
        return tuple(transformed), report

    def export(
        self,
        records: Sequence[TransformedRecord],
        report: TransformReport,
    ) -> tuple[Path, Path, str]:
        """Étape 3/3 : Export structuré JSON (avec rapport qualité) et CSV sécurisé."""
        logger.info("Étape 3/3 [Export] : écriture vers %s", self._output_dir)
        json_path, csv_path, repro_hash = exporter_donnees_transformees(
            records,
            report,
            self._output_dir,
        )
        logger.info(
            "Étape 3/3 [Export] terminée : %d enregistrement(s) exporté(s)",
            len(records),
        )
        return json_path, csv_path, repro_hash

    def run(self) -> TransformPipelineResult:
        """Exécute séquentiellement lecture -> traitement -> export."""
        raw_records = self.lecture()
        records, report = self.traitement(raw_records)
        json_path, csv_path, repro_hash = self.export(records, report)
        return TransformPipelineResult(
            records=records,
            report=report,
            json_path=json_path,
            csv_path=csv_path,
            reproducibility_hash=repro_hash,
        )
