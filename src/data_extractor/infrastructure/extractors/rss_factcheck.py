"""Extracteur pour les flux RSS de fact-checking (Les Décodeurs, AFP Factuel)."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

import feedparser
from bs4 import BeautifulSoup

from data_extractor.infrastructure.extractors.base import (
    BaseExtractor,
    RawItem,
)
from data_extractor.infrastructure.http_client import (
    HttpClientError,
    SecureHttpClient,
)

logger = logging.getLogger("data_extractor.extractors.rss")


@dataclass(frozen=True, slots=True)
class RssFeedSpec:
    """Description déclarative d'un flux RSS public autorisé."""

    name: str
    feed_url: str
    allowed_domains: tuple[str, ...]
    language: str = "fr"
    label: str = "fact_check"


LES_DECODEURS_FEED = RssFeedSpec(
    name="rss_les_decodeurs",
    feed_url="https://www.lemonde.fr/les-decodeurs/rss_full.xml",
    allowed_domains=("lemonde.fr",),
    language="fr",
    label="fact_check",
)

AFP_FACTUEL_FEED = RssFeedSpec(
    name="rss_afp_factuel",
    feed_url="https://factuel.afp.com/rss.xml",
    allowed_domains=("afp.com",),
    language="fr",
    label="fact_check",
)

DEFAULT_RSS_FEEDS: dict[str, RssFeedSpec] = {
    LES_DECODEURS_FEED.name: LES_DECODEURS_FEED,
    AFP_FACTUEL_FEED.name: AFP_FACTUEL_FEED,
}


def _extract_images_from_html_fragment(raw_html: str) -> list[str]:
    """Extrait les attributs src des balises <img> présentes dans un fragment HTML."""
    if not raw_html:
        return []
    soup = BeautifulSoup(raw_html, "html.parser")
    urls: list[str] = []
    for img_tag in soup.find_all("img"):
        src = img_tag.get("src")
        if isinstance(src, str) and src.strip():
            urls.append(src.strip())
    return urls


def _extract_og_images_from_html_page(raw_html: str) -> list[str]:
    """Extrait les images principales déclarées via OpenGraph ou Twitter Card."""
    if not raw_html:
        return []
    soup = BeautifulSoup(raw_html, "html.parser")
    urls: list[str] = []
    for attr_name, attr_value in (("property", "og:image"), ("name", "twitter:image")):
        for meta in soup.find_all("meta", attrs={attr_name: attr_value}):
            content = meta.get("content")
            if isinstance(content, str) and content.strip():
                urls.append(content.strip())
    return urls


def _extract_images_from_rss_entry(entry: Any, raw_html_body: str) -> list[str]:
    """Collecte les URLs d'images depuis media:content, media:thumbnail, enclosure et HTML."""
    candidates: list[str] = []

    for media in entry.get("media_content", []) or []:
        url = media.get("url")
        media_type = str(media.get("type", ""))
        if isinstance(url, str) and url.strip():
            if not media_type or media_type.startswith("image/"):
                candidates.append(url.strip())

    for thumb in entry.get("media_thumbnail", []) or []:
        url = thumb.get("url")
        if isinstance(url, str) and url.strip():
            candidates.append(url.strip())

    for enclosure in entry.get("enclosures", []) or []:
        href = enclosure.get("href") or enclosure.get("url")
        enc_type = str(enclosure.get("type", ""))
        if isinstance(href, str) and href.strip():
            if not enc_type or enc_type.startswith("image/"):
                candidates.append(href.strip())

    candidates.extend(_extract_images_from_html_fragment(raw_html_body))
    return list(dict.fromkeys(candidates))


class RssFactCheckExtractor(BaseExtractor):
    """Extrait articles texte + images depuis un flux RSS média (feedparser + BeautifulSoup)."""

    source_type = "rss_html"

    def __init__(
        self,
        *,
        http_client: SecureHttpClient,
        feed: RssFeedSpec,
        enrich_missing_images: bool = True,
    ) -> None:
        self._http = http_client
        self._feed = feed
        self._enrich_missing_images = enrich_missing_images
        self.source_name = feed.name

    def connect(self) -> str:
        """Vérifie robots.txt puis télécharge le flux XML RSS en HTTPS."""
        if not self._http.is_allowed_by_robots(self._feed.feed_url):
            raise PermissionError(
                f"Collecte refusée par robots.txt pour le flux {self._feed.feed_url}"
            )
        logger.info("Connexion au flux RSS %s", self._feed.name)
        return self._http.get_text(
            self._feed.feed_url,
            allowed_domains=self._feed.allowed_domains,
        )

    def parse(self, raw_payload: Any, *, max_items: int = 20) -> list[RawItem]:
        """Parse le flux XML RSS et enrichit éventuellement les images via og:image."""
        if not isinstance(raw_payload, str):
            raise TypeError("Le payload RSS doit être une chaîne XML.")

        parsed_feed = feedparser.parse(raw_payload)
        if getattr(parsed_feed, "bozo", False) and not parsed_feed.entries:
            logger.warning("Flux XML malformé ou vide pour %s", self._feed.name)
            return []

        entries = parsed_feed.entries if max_items == 0 else parsed_feed.entries[: max(0, max_items)]
        items: list[RawItem] = []
        for entry in entries:
            link = str(entry.get("link", "")).strip()
            title = str(entry.get("title", "")).strip()
            if not link or not title:
                continue

            raw_text = str(entry.get("summary") or entry.get("description") or "")
            contents = entry.get("content")
            if isinstance(contents, list) and contents:
                first_content = contents[0]
                if isinstance(first_content, dict) and first_content.get("value"):
                    raw_text = str(first_content["value"])

            published_raw = entry.get("published") or entry.get("updated")
            author = entry.get("author")
            image_urls = _extract_images_from_rss_entry(entry, raw_text)

            if not image_urls and self._enrich_missing_images:
                image_urls = self._fetch_fallback_og_images(link)

            items.append(
                RawItem(
                    title=title,
                    raw_text=raw_text,
                    url=link,
                    published_raw=str(published_raw) if published_raw else None,
                    language=self._feed.language,
                    author=str(author) if author else None,
                    label=self._feed.label,
                    image_urls=tuple(image_urls),
                )
            )

        logger.info("Parsing RSS %s terminé : %d item(s)", self._feed.name, len(items))
        return items

    def _fetch_fallback_og_images(self, article_url: str) -> list[str]:
        """Tente de récupérer une image og:image sur la page HTML de l'article (robots.txt respecté)."""
        try:
            if not self._http.is_allowed_by_robots(article_url):
                return []
            page_html = self._http.get_text(
                article_url,
                allowed_domains=self._feed.allowed_domains,
            )
            return _extract_og_images_from_html_page(page_html)
        except (HttpClientError, ValueError) as exc:
            logger.debug("Enrichissement og:image ignoré pour %s (%s)", article_url, type(exc).__name__)
            return []
