"""Tests unitaires hors-ligne pour les fonctions pures de transformation multimodale."""

from __future__ import annotations

import unicodedata

import pytest

from data_extractor.domain.transform_models import TransformConfig
from data_extractor.domain.transformers import (
    extraire_domaine,
    mappe_label,
    nettoie_texte,
    normalise_date,
    normalise_langue,
    transforme_enregistrement,
    valide_image,
    verifie_association_texte_image,
)


class TestNettoieTexte:
    """Vérifie la normalisation Unicode, suppression HTML/URLs résiduelles et espaces."""

    def test_nettoie_texte_normalise_unicode_et_supprime_bruit(self) -> None:
        decomposed = unicodedata.normalize("NFD", "Désinformation climatique")
        raw = f"<p>  {decomposed}   voir https://spam.example/x  </p><script>x=1</script>\n\tFin."
        cleaned = nettoie_texte(raw)
        assert cleaned == unicodedata.normalize("NFC", "Désinformation climatique voir Fin.")

    def test_nettoie_texte_vide_ou_none(self) -> None:
        assert nettoie_texte(None) == ""
        assert nettoie_texte("   \n\t  ") == ""


class TestNormalisationsEtMapping:
    """Vérifie la normalisation des dates, langues, domaines et labels IA."""

    def test_normalise_date_extrait_iso_annee_et_mois(self) -> None:
        iso, annee, mois = normalise_date("2026-12-01T14:30:00+01:00")
        assert iso == "2026-12-01T13:30:00+00:00"
        assert annee == 2026
        assert mois == 12

        assert normalise_date("date-invalide") == (None, None, None)
        assert normalise_date(None) == (None, None, None)

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("fr", "fr"),
            ("FR", "fr"),
            ("french", "fr"),
            ("français", "fr"),
            ("english", "en"),
            ("EN", "en"),
            ("es", "es"),
            ("", "inconnu"),
            (None, "inconnu"),
            ("langue_inconnue_123", "inconnu"),
        ],
    )
    def test_normalise_langue(self, raw: str | None, expected: str) -> None:
        assert normalise_langue(raw) == expected

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("fact_check", "verifie_factcheck"),
            ("FACT_CHECK", "verifie_factcheck"),
            ("unlabeled_news", "non_labellise"),
            ("", "non_labellise"),
            (None, "non_labellise"),
            ("satire", "autre"),
        ],
    )
    def test_mappe_label(self, raw: str | None, expected: str) -> None:
        assert mappe_label(raw) == expected

    def test_extraire_domaine_propre(self) -> None:
        assert extraire_domaine("https://www.lemonde.fr/les-decodeurs/article.html") == "lemonde.fr"
        assert extraire_domaine("https://factuel.afp.com/doc") == "factuel.afp.com"
        assert extraire_domaine("invalide") == ""


class TestValidationImageEtAssociation:
    """Vérifie valide_image() et la cohérence de l'association texte-image."""

    def test_valide_image_accepte_image_https_accessible_et_mime_valide(self) -> None:
        ok, fmt, reason = valide_image(
            {
                "url": "https://img.lemde.fr/photo.jpg",
                "accessible": True,
                "content_type": "image/jpeg",
                "content_length": 42000,
            }
        )
        assert ok is True
        assert fmt == "jpeg"
        assert reason is None

    @pytest.mark.parametrize(
        "bad_img",
        [
            {"url": "http://img.lemde.fr/photo.jpg", "accessible": True, "content_type": "image/jpeg"},
            {"url": "https://127.0.0.1/photo.jpg", "accessible": True, "content_type": "image/jpeg"},
            {"url": "https://img.lemde.fr/photo.jpg", "accessible": False, "content_type": "image/jpeg"},
            {"url": "https://img.lemde.fr/icon.svg", "accessible": True, "content_type": "image/svg+xml"},
            {"url": "https://img.lemde.fr/page.html", "accessible": True, "content_type": "text/html"},
            {"url": "", "accessible": True, "content_type": "image/png"},
        ],
    )
    def test_valide_image_rejette_images_non_exploitables(self, bad_img: dict[str, object]) -> None:
        ok, fmt, reason = valide_image(bad_img)
        assert ok is False
        assert fmt is None
        assert reason is not None

    def test_verifie_association_texte_image_statuts(self) -> None:
        # Couple complet : texte >= 3 mots + au moins une image valide
        assert verifie_association_texte_image(
            nb_mots_texte=12,
            nb_images_valides=1,
            min_text_words=3,
        ) == (True, "multimodal_complet")

        # Texte exploitable mais aucune image valide
        assert verifie_association_texte_image(
            nb_mots_texte=12,
            nb_images_valides=0,
            min_text_words=3,
        ) == (False, "texte_seul")

        # Image valide mais texte insuffisant
        assert verifie_association_texte_image(
            nb_mots_texte=1,
            nb_images_valides=1,
            min_text_words=3,
        ) == (False, "image_seule")

        # Ni texte suffisant ni image valide
        assert verifie_association_texte_image(
            nb_mots_texte=0,
            nb_images_valides=0,
            min_text_words=3,
        ) == (False, "incomplet")


class TestTransformeEnregistrement:
    """Vérifie le mapping complet, les colonnes générées et la reproductibilité."""

    def test_transforme_enregistrement_genere_colonnes_et_est_deterministe(self) -> None:
        raw_record = {
            "record_id": "rec_abc123",
            "source": "rss_les_decodeurs",
            "source_type": "rss_html",
            "title": "  Intox sur une <b>loi</b> européenne  ",
            "text": "<p>Vérification complète par les journalistes sur cette rumeur virale.</p>",
            "url": "https://www.lemonde.fr/les-decodeurs/article/intox.html",
            "published_at": "2026-12-01T10:00:00+00:00",
            "language": "french",
            "author_hash": "deadbeef01",
            "label": "fact_check",
            "extracted_at": "2026-12-06T18:00:00+00:00",
            "images": [
                {
                    "url": "https://img.lemde.fr/broken.jpg",
                    "accessible": False,
                    "content_type": None,
                    "local_path": None,
                },
                {
                    "url": "https://img.lemde.fr/hero.webp",
                    "accessible": True,
                    "content_type": "image/webp",
                    "local_path": "data/output/images/rec_abc123_2.webp",
                },
            ],
        }
        config = TransformConfig(min_text_words=3)

        t1 = transforme_enregistrement(raw_record, config=config)
        t2 = transforme_enregistrement(raw_record, config=config)

        assert t1 == t2  # Reproductibilité stricte
        assert t1.id_publication == "rec_abc123"
        assert t1.titre == "Intox sur une loi européenne"
        assert t1.contenu == "Vérification complète par les journalistes sur cette rumeur virale."
        assert t1.texte_complet == f"{t1.titre}. {t1.contenu}"
        assert t1.domaine_source == "lemonde.fr"
        assert t1.langue == "fr"
        assert t1.annee_publication == 2026
        assert t1.mois_publication == 12
        assert t1.nb_mots_titre == 5
        assert t1.nb_mots_texte == 9
        assert t1.nb_images_total == 2
        assert t1.nb_images_valides == 1
        assert t1.image_url == "https://img.lemde.fr/hero.webp"
        assert t1.image_format == "webp"
        assert t1.image_accessible is True
        assert t1.image_locale == "data/output/images/rec_abc123_2.webp"
        assert t1.association_texte_image_valide is True
        assert t1.statut_modalite == "multimodal_complet"
        assert t1.label_normalise == "verifie_factcheck"
        assert len(t1.empreinte_contenu) == 64
