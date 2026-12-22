"""Extracteur pour l'API REST NewsData.io (JSON multimodal, clé via variable d'environnement)."""

from __future__ import annotations

import logging
import os
from typing import Any

from data_extractor.domain.validators import (
    validate_cli_query,
    validate_language_code,
)
from data_extractor.infrastructure.extractors.base import (
    BaseExtractor,
    ConfigurationError,
    RawItem,
)
from data_extractor.infrastructure.http_client import SecureHttpClient

logger = logging.getLogger("data_extractor.extractors.newsdata")

NEWSDATA_ENDPOINT = "https://newsdata.io/api/1/latest"
NEWSDATA_ALLOWED_DOMAINS = ("newsdata.io",)


class NewsDataExtractor(BaseExtractor):
    """Interroge l'API REST NewsData.io dans le respect des quotas et sans secret codé en dur."""

    source_name = "newsdata_api"
    source_type = "api_json"

    def __init__(
        self,
        *,
        http_client: SecureHttpClient,
        api_key: str | None = None,
        language: str = "fr",
        query: str | None = None,
        max_page_size: int = 10,
        max_pages: int = 1,
    ) -> None:
        resolved_key = (api_key if api_key is not None else os.environ.get("NEWSDATA_API_KEY", "")).strip()
        if not resolved_key:
            raise ConfigurationError(
                "Clé API NewsData.io manquante : définissez la variable d'environnement NEWSDATA_API_KEY."
            )

        self._http = http_client
        self._api_key = resolved_key
        self._language = validate_language_code(language)
        self._query = validate_cli_query(query) if query else None
        # Le palier gratuit NewsData limite size à 10 résultats par appel
        self._page_size = max(1, min(max_page_size, 10))
        self._max_pages = max(1, min(max_pages, 20))

    def connect(self) -> dict[str, Any]:
        """Interroge NewsData.io sur 1 à max_pages pages (suivi contrôlé du curseur nextPage)."""
        all_results: list[dict[str, Any]] = []
        next_page: str | None = None
        pages_fetched = 0

        for _ in range(self._max_pages):
            params: dict[str, str] = {
                "apikey": self._api_key,
                "language": self._language,
                "size": str(self._page_size),
            }
            if self._query:
                params["q"] = self._query
            if next_page:
                params["page"] = next_page

            logger.info(
                "Appel API NewsData.io page %d/%d (lang=%s, size=%d, query=%s)",
                pages_fetched + 1,
                self._max_pages,
                self._language,
                self._page_size,
                bool(self._query),
            )
            payload = self._http.get_json(
                NEWSDATA_ENDPOINT,
                params=params,
                allowed_domains=NEWSDATA_ALLOWED_DOMAINS,
            )

            status = payload.get("status")
            if status != "success":
                results_info = payload.get("results")
                error_code = (
                    results_info.get("code")
                    if isinstance(results_info, dict)
                    else "unknown_error"
                )
                raise RuntimeError(f"Erreur API NewsData.io : {error_code}")

            page_results = payload.get("results")
            if isinstance(page_results, list):
                all_results.extend(item for item in page_results if isinstance(item, dict))

            pages_fetched += 1
            raw_next = payload.get("nextPage")
            next_page = str(raw_next).strip() if isinstance(raw_next, str) and raw_next.strip() else None
            if not next_page:
                break

        return {
            "status": "success",
            "pages_fetched": pages_fetched,
            "results": all_results,
        }

    def parse(self, raw_payload: Any, *, max_items: int = 20) -> list[RawItem]:
        """Extrait les articles (texte + image_url) depuis le JSON retourné par NewsData.io."""
        if not isinstance(raw_payload, dict):
            raise TypeError("Le payload NewsData.io doit être un dictionnaire JSON.")

        raw_results = raw_payload.get("results")
        if not isinstance(raw_results, list):
            return []

        selected = raw_results if max_items == 0 else raw_results[: max(0, max_items)]
        items: list[RawItem] = []
        for entry in selected:
            if not isinstance(entry, dict):
                continue

            link = str(entry.get("link") or "").strip()
            title = str(entry.get("title") or "").strip()
            if not link or not title:
                continue

            raw_text = str(entry.get("description") or entry.get("content") or "")
            creators = entry.get("creator")
            author: str | None = None
            if isinstance(creators, list) and creators:
                author = str(creators[0])
            elif isinstance(creators, str) and creators.strip():
                author = creators.strip()

            image_url = entry.get("image_url")
            image_urls = (str(image_url).strip(),) if isinstance(image_url, str) and image_url.strip() else ()

            items.append(
                RawItem(
                    title=title,
                    raw_text=raw_text,
                    url=link,
                    published_raw=str(entry["pubDate"]) if entry.get("pubDate") else None,
                    language=self._language,
                    author=author,
                    label="unlabeled_news",
                    image_urls=image_urls,
                )
            )

        logger.info("Parsing NewsData.io terminé : %d item(s)", len(items))
        return items
