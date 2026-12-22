"""Fonctions pures et modulaires de transformation : nettoyage, normalisation, mapping, validation."""

from __future__ import annotations

import hashlib
import re
import unicodedata
from collections.abc import Mapping
from datetime import datetime
from typing import Any
from urllib.parse import urlparse

from data_extractor.domain.cleaner import build_record_id, clean_html_text, normalize_datetime
from data_extractor.domain.transform_models import TransformConfig, TransformedRecord
from data_extractor.domain.validators import (
    ValidationError,
    validate_image_content_type,
    validate_public_https_url,
)

_INLINE_URL_RE = re.compile(r"https?://\S+|www\.\S+", re.IGNORECASE)
_WHITESPACE_RE = re.compile(r"\s+")
_WORD_RE = re.compile(r"\b\w+\b", re.UNICODE)
_ISO_LANG_RE = re.compile(r"^[a-z]{2}$")

_LANGUAGE_ALIASES: dict[str, str] = {
    "fr": "fr",
    "fra": "fr",
    "fre": "fr",
    "french": "fr",
    "français": "fr",
    "francais": "fr",
    "en": "en",
    "eng": "en",
    "english": "en",
    "anglais": "en",
    "es": "es",
    "spanish": "es",
    "de": "de",
    "german": "de",
    "it": "it",
    "italian": "it",
}

_LABEL_MAPPING: dict[str, str] = {
    "fact_check": "verifie_factcheck",
    "factcheck": "verifie_factcheck",
    "verifie_factcheck": "verifie_factcheck",
    "fake": "desinformation",
    "fakeddit_fake": "desinformation",
    "desinformation": "desinformation",
    "real": "fiable",
    "fakeddit_real": "fiable",
    "fiable": "fiable",
    "unlabeled_news": "non_labellise",
    "non_labellise": "non_labellise",
}

_MIME_TO_SHORT_FORMAT: dict[str, str] = {
    "image/jpeg": "jpeg",
    "image/jpg": "jpeg",
    "image/png": "png",
    "image/webp": "webp",
    "image/gif": "gif",
}


def nettoie_texte(raw_text: str | None, *, strip_urls: bool = True) -> str:
    """Nettoie un texte brut : suppression HTML/scripts, normalisation Unicode NFC, retrait URLs."""
    cleaned = clean_html_text(raw_text)
    if not cleaned:
        return ""
    cleaned = unicodedata.normalize("NFC", cleaned)
    if strip_urls:
        cleaned = _INLINE_URL_RE.sub(" ", cleaned)
    return _WHITESPACE_RE.sub(" ", cleaned).strip()


def normalise_date(raw_date: str | None) -> tuple[str | None, int | None, int | None]:
    """Normalise une date en ISO-8601 UTC et extrait (date_iso, annee, mois)."""
    iso_utc = normalize_datetime(raw_date)
    if iso_utc is None:
        return None, None, None
    dt = datetime.fromisoformat(iso_utc)
    return iso_utc, dt.year, dt.month


def normalise_langue(raw_language: str | None) -> str:
    """Normalise un libellé ou code langue vers un code ISO 639-1 (ou 'inconnu')."""
    if not raw_language or not raw_language.strip():
        return "inconnu"
    candidate = unicodedata.normalize("NFC", raw_language.strip().lower())
    if candidate in _LANGUAGE_ALIASES:
        return _LANGUAGE_ALIASES[candidate]
    if _ISO_LANG_RE.fullmatch(candidate):
        return candidate
    return "inconnu"


def mappe_label(raw_label: str | None) -> str:
    """Applique le mapping déterministe des labels sources vers la taxonomie IA cible."""
    if not raw_label or not raw_label.strip():
        return "non_labellise"
    normalized = raw_label.strip().lower()
    if normalized in _LABEL_MAPPING:
        return _LABEL_MAPPING[normalized]
    # Support des labels composites avec sous-classe (ex: "fakeddit_fake:manipulated_content")
    prefix = normalized.split(":", maxsplit=1)[0]
    return _LABEL_MAPPING.get(prefix, "autre")


def extraire_domaine(url: str | None) -> str:
    """Extrait le nom de domaine normalisé (sans préfixe www.) depuis une URL."""
    if not url or not url.strip():
        return ""
    host = (urlparse(url.strip()).hostname or "").lower()
    if host.startswith("www."):
        host = host[4:]
    return host


def valide_image(image_payload: Mapping[str, Any]) -> tuple[bool, str | None, str | None]:
    """Valide qu'une image est HTTPS publique, accessible et d'un format bitmap exploitable."""
    raw_url = str(image_payload.get("url") or "").strip()
    try:
        validate_public_https_url(raw_url)
    except ValidationError as exc:
        return False, None, str(exc)

    accessible = image_payload.get("accessible")
    if isinstance(accessible, str):
        is_accessible = accessible.strip().lower() == "true"
    else:
        is_accessible = bool(accessible)

    if not is_accessible:
        return False, None, "Image marquée inaccessible."

    raw_mime = image_payload.get("content_type")
    mime = validate_image_content_type(str(raw_mime) if raw_mime is not None else None)
    if mime is None:
        return False, None, "Type MIME image absent ou non autorisé."

    return True, _MIME_TO_SHORT_FORMAT[mime], None


def verifie_association_texte_image(
    *,
    nb_mots_texte: int,
    nb_images_valides: int,
    min_text_words: int = 3,
) -> tuple[bool, str]:
    """Évalue la complétude du couple multimodal (texte exploitable + image valide)."""
    has_text = nb_mots_texte >= max(1, min_text_words)
    has_image = nb_images_valides >= 1

    if has_text and has_image:
        return True, "multimodal_complet"
    if has_text and not has_image:
        return False, "texte_seul"
    if not has_text and has_image:
        return False, "image_seule"
    return False, "incomplet"


def _compte_mots(text: str) -> int:
    return len(_WORD_RE.findall(text))


def _extrait_images_brutes(raw_record: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    """Uniformise la représentation des images entre entrée JSON (liste) et CSV (colonnes à plat)."""
    images_field = raw_record.get("images")
    if isinstance(images_field, list):
        return [img for img in images_field if isinstance(img, Mapping)]

    # Support des lignes issues de dataset.csv (colonnes image_url / image_accessible / ...)
    flat_url = str(raw_record.get("image_url") or "").strip()
    if flat_url:
        return [
            {
                "url": flat_url,
                "accessible": raw_record.get("image_accessible", False),
                "content_type": raw_record.get("image_content_type"),
                "local_path": raw_record.get("image_local_path") or None,
            }
        ]
    return []


def _calcule_empreinte_contenu(
    *,
    titre: str,
    contenu: str,
    image_url: str | None,
) -> str:
    """Calcule une empreinte SHA-256 déterministe du couple texte+image pour déduplication/audit."""
    payload = f"{titre.lower()}||{contenu.lower()}||{(image_url or '').lower()}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _selectionne_image_principale(
    raw_images: list[Mapping[str, Any]],
) -> tuple[str | None, str | None, bool, str | None, int]:
    """Valide les images et sélectionne de façon déterministe l'image principale exploitable."""
    valid_images: list[tuple[Mapping[str, Any], str]] = []
    for img in raw_images:
        is_valid, fmt, _ = valide_image(img)
        if is_valid and fmt is not None:
            valid_images.append((img, fmt))

    if valid_images:
        primary_img, primary_fmt = valid_images[0]
        image_url = str(primary_img.get("url") or "").strip() or None
        local_raw = primary_img.get("local_path")
        image_locale = str(local_raw).strip() if local_raw else None
        return image_url, primary_fmt, True, image_locale, len(valid_images)

    if raw_images:
        first_url = str(raw_images[0].get("url") or "").strip() or None
        return first_url, None, False, None, 0

    return None, None, False, None, 0


def transforme_enregistrement(
    raw_record: Mapping[str, Any],
    *,
    config: TransformConfig = TransformConfig(),
) -> TransformedRecord:
    """Applique nettoyage, normalisation, validation d'images, mapping et génération de colonnes."""
    source = str(raw_record.get("source") or "inconnu").strip()
    type_source = str(raw_record.get("source_type") or "inconnu").strip()
    url_article = str(raw_record.get("url") or "").strip()
    if not url_article:
        raise ValueError("Champ obligatoire 'url' absent dans l'enregistrement brut.")

    record_id = str(raw_record.get("record_id") or "").strip() or build_record_id(source, url_article)
    titre = nettoie_texte(str(raw_record.get("title") or ""), strip_urls=config.strip_inline_urls)
    contenu = nettoie_texte(str(raw_record.get("text") or ""), strip_urls=config.strip_inline_urls)
    texte_complet = f"{titre}. {contenu}" if (titre and contenu) else (titre or contenu)

    nb_mots_titre = _compte_mots(titre)
    nb_mots_texte = _compte_mots(contenu)
    date_pub, annee_pub, mois_pub = normalise_date(
        str(raw_record["published_at"]) if raw_record.get("published_at") else None
    )
    date_extraction = normalize_datetime(
        str(raw_record["extracted_at"]) if raw_record.get("extracted_at") else None
    )
    langue = normalise_langue(str(raw_record["language"]) if raw_record.get("language") else None)
    raw_label = str(raw_record["label"]).strip() if raw_record.get("label") else None
    auteur_hash_raw = raw_record.get("author_hash")
    auteur_hash = str(auteur_hash_raw).strip() if auteur_hash_raw else None

    raw_images = _extrait_images_brutes(raw_record)
    image_url, image_format, image_accessible, image_locale, nb_valid_imgs = (
        _selectionne_image_principale(raw_images)
    )

    mots_exploitables = nb_mots_texte if nb_mots_texte > 0 else nb_mots_titre
    assoc_valide, statut_modalite = verifie_association_texte_image(
        nb_mots_texte=mots_exploitables,
        nb_images_valides=nb_valid_imgs,
        min_text_words=config.min_text_words,
    )

    return TransformedRecord(
        id_publication=record_id,
        empreinte_contenu=_calcule_empreinte_contenu(
            titre=titre,
            contenu=contenu,
            image_url=image_url,
        ),
        source=source,
        type_source=type_source,
        domaine_source=extraire_domaine(url_article),
        url_article=url_article,
        auteur_hash=auteur_hash,
        date_extraction=date_extraction,
        titre=titre,
        contenu=contenu,
        texte_complet=texte_complet,
        langue=langue,
        nb_mots_titre=nb_mots_titre,
        nb_mots_texte=nb_mots_texte,
        longueur_texte=len(texte_complet),
        date_publication=date_pub,
        annee_publication=annee_pub,
        mois_publication=mois_pub,
        image_url=image_url,
        image_format=image_format,
        image_accessible=image_accessible,
        image_locale=image_locale,
        nb_images_total=len(raw_images),
        nb_images_valides=nb_valid_imgs,
        association_texte_image_valide=assoc_valide,
        statut_modalite=statut_modalite,
        label_brut=raw_label,
        label_normalise=mappe_label(raw_label),
    )
