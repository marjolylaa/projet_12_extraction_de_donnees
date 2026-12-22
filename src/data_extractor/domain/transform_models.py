"""Modèles immuables pour le pipeline de transformation des données multimodales."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from data_extractor.domain.cleaner import sanitize_csv_cell

TRANSFORM_SCHEMA_VERSION = "1.0"

TRANSFORMED_CSV_FIELDNAMES: tuple[str, ...] = (
    "id_publication",
    "empreinte_contenu",
    "source",
    "type_source",
    "domaine_source",
    "url_article",
    "auteur_hash",
    "date_extraction",
    "titre",
    "contenu",
    "texte_complet",
    "langue",
    "nb_mots_titre",
    "nb_mots_texte",
    "longueur_texte",
    "date_publication",
    "annee_publication",
    "mois_publication",
    "image_url",
    "image_format",
    "image_accessible",
    "image_locale",
    "nb_images_total",
    "nb_images_valides",
    "association_texte_image_valide",
    "statut_modalite",
    "label_brut",
    "label_normalise",
)


@dataclass(frozen=True, slots=True)
class TransformConfig:
    """Paramètres reproductibles d'une exécution du pipeline de transformation."""

    min_text_words: int = 3
    only_multimodal: bool = False
    strip_inline_urls: bool = True


@dataclass(frozen=True, slots=True)
class TransformedRecord:
    """Enregistrement transformé, normalisé et enrichi prêt pour NLP, Vision et classification."""

    id_publication: str
    empreinte_contenu: str
    source: str
    type_source: str
    domaine_source: str
    url_article: str
    auteur_hash: str | None
    date_extraction: str | None
    titre: str
    contenu: str
    texte_complet: str
    langue: str
    nb_mots_titre: int
    nb_mots_texte: int
    longueur_texte: int
    date_publication: str | None
    annee_publication: int | None
    mois_publication: int | None
    image_url: str | None
    image_format: str | None
    image_accessible: bool
    image_locale: str | None
    nb_images_total: int
    nb_images_valides: int
    association_texte_image_valide: bool
    statut_modalite: str
    label_brut: str | None
    label_normalise: str

    def to_dict(self) -> dict[str, Any]:
        """Sérialise l'enregistrement transformé en dictionnaire JSON."""
        return {
            "id_publication": self.id_publication,
            "empreinte_contenu": self.empreinte_contenu,
            "source": self.source,
            "type_source": self.type_source,
            "domaine_source": self.domaine_source,
            "url_article": self.url_article,
            "auteur_hash": self.auteur_hash,
            "date_extraction": self.date_extraction,
            "titre": self.titre,
            "contenu": self.contenu,
            "texte_complet": self.texte_complet,
            "langue": self.langue,
            "nb_mots_titre": self.nb_mots_titre,
            "nb_mots_texte": self.nb_mots_texte,
            "longueur_texte": self.longueur_texte,
            "date_publication": self.date_publication,
            "annee_publication": self.annee_publication,
            "mois_publication": self.mois_publication,
            "image_url": self.image_url,
            "image_format": self.image_format,
            "image_accessible": self.image_accessible,
            "image_locale": self.image_locale,
            "nb_images_total": self.nb_images_total,
            "nb_images_valides": self.nb_images_valides,
            "association_texte_image_valide": self.association_texte_image_valide,
            "statut_modalite": self.statut_modalite,
            "label_brut": self.label_brut,
            "label_normalise": self.label_normalise,
        }

    def to_csv_row(self) -> dict[str, str]:
        """Convertit l'enregistrement en ligne CSV avec protection anti-injection de formules."""
        raw_row: dict[str, str] = {
            "id_publication": self.id_publication,
            "empreinte_contenu": self.empreinte_contenu,
            "source": self.source,
            "type_source": self.type_source,
            "domaine_source": self.domaine_source,
            "url_article": self.url_article,
            "auteur_hash": self.auteur_hash or "",
            "date_extraction": self.date_extraction or "",
            "titre": self.titre,
            "contenu": self.contenu,
            "texte_complet": self.texte_complet,
            "langue": self.langue,
            "nb_mots_titre": str(self.nb_mots_titre),
            "nb_mots_texte": str(self.nb_mots_texte),
            "longueur_texte": str(self.longueur_texte),
            "date_publication": self.date_publication or "",
            "annee_publication": str(self.annee_publication) if self.annee_publication is not None else "",
            "mois_publication": str(self.mois_publication) if self.mois_publication is not None else "",
            "image_url": self.image_url or "",
            "image_format": self.image_format or "",
            "image_accessible": str(self.image_accessible),
            "image_locale": self.image_locale or "",
            "nb_images_total": str(self.nb_images_total),
            "nb_images_valides": str(self.nb_images_valides),
            "association_texte_image_valide": str(self.association_texte_image_valide),
            "statut_modalite": self.statut_modalite,
            "label_brut": self.label_brut or "",
            "label_normalise": self.label_normalise,
        }
        return {k: sanitize_csv_cell(v) for k, v in raw_row.items()}


@dataclass(slots=True)
class TransformReport:
    """Rapport d'audit qualité généré à chaque exécution du pipeline de transformation."""

    total_lus: int = 0
    total_transformes: int = 0
    doublons_ignores: int = 0
    rejets_erreurs: int = 0
    filtres_non_multimodaux: int = 0
    multimodaux_complets: int = 0
    texte_seul: int = 0
    image_seule: int = 0
    incomplets: int = 0
    repartition_labels: dict[str, int] = field(default_factory=dict)
    erreurs: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Sérialise le rapport d'audit en dictionnaire JSON."""
        taux_multimodal = (
            round(self.multimodaux_complets / self.total_transformes, 4)
            if self.total_transformes > 0
            else 0.0
        )
        return {
            "total_lus": self.total_lus,
            "total_transformes": self.total_transformes,
            "doublons_ignores": self.doublons_ignores,
            "rejets_erreurs": self.rejets_erreurs,
            "filtres_non_multimodaux": self.filtres_non_multimodaux,
            "multimodaux_complets": self.multimodaux_complets,
            "texte_seul": self.texte_seul,
            "image_seule": self.image_seule,
            "incomplets": self.incomplets,
            "taux_association_texte_image_valide": taux_multimodal,
            "repartition_labels": dict(sorted(self.repartition_labels.items())),
            "erreurs": list(self.erreurs),
        }
