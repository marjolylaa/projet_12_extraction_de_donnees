"""Tests unitaires hors-ligne pour les extracteurs RSS Fact-Checking et NewsData.io."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from data_extractor.infrastructure.extractors.base import ConfigurationError
from data_extractor.infrastructure.extractors.newsdata_api import (
    NewsDataExtractor,
)
from data_extractor.infrastructure.extractors.rss_factcheck import (
    LES_DECODEURS_FEED,
    RssFactCheckExtractor,
)
from data_extractor.infrastructure.http_client import SecureHttpClient

SAMPLE_RSS_XML = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:media="http://search.yahoo.com/mrss/">
  <channel>
    <title>Les Décodeurs - Le Monde</title>
    <item>
      <title><![CDATA[Intox sur une &laquo; taxe climatique &raquo;]]></title>
      <link>https://www.lemonde.fr/les-decodeurs/article/2026/12/01/intox-taxe.html</link>
      <description><![CDATA[<p>Voici le <b>fact-check</b> complet.</p><img src="https://img.lemde.fr/inline.jpg" />]]></description>
      <pubDate>Tue, 01 Dec 2026 10:00:00 +0100</pubDate>
      <author>marie.curie@lemonde.fr</author>
      <media:content url="https://img.lemde.fr/hero.jpg" type="image/jpeg" />
    </item>
    <item>
      <title>Article sans image dans le flux</title>
      <link>https://www.lemonde.fr/les-decodeurs/article/2026/12/02/sans-img.html</link>
      <description><![CDATA[<p>Texte simple sans balise image.</p>]]></description>
      <pubDate>Wed, 02 Dec 2026 08:30:00 +0000</pubDate>
    </item>
  </channel>
</rss>
"""

SAMPLE_ARTICLE_HTML = """<!doctype html>
<html>
  <head>
    <meta property="og:image" content="https://img.lemde.fr/og_fallback.png" />
  </head>
  <body><article><p>Contenu complet.</p></article></body>
</html>
"""

SAMPLE_NEWSDATA_JSON = {
    "status": "success",
    "totalResults": 2,
    "results": [
        {
            "article_id": "nd_001",
            "title": "  Analyse d'une vidéo virale  ",
            "link": "https://www.example-news.fr/analyse-video",
            "creator": ["Journaliste Test"],
            "description": "<p>Résumé de la vérification multimodale.</p>",
            "content": None,
            "pubDate": "2026-12-03 14:15:00",
            "image_url": "https://cdn.example-news.fr/thumb.webp",
            "language": "french",
        },
        {
            "article_id": "nd_002",
            "title": "Article sans image",
            "link": "https://www.example-news.fr/texte-seul",
            "creator": None,
            "description": "Uniquement du texte.",
            "pubDate": "2026-12-03 16:00:00",
            "image_url": None,
            "language": "french",
        },
    ],
}


class TestRssFactCheckExtractor:
    """Vérifie connexion, parsing XML/HTML, enrichissement og:image et nettoyage RSS."""

    def test_connect_parse_clean_extracts_text_and_images(self) -> None:
        http = MagicMock(spec=SecureHttpClient)
        http.is_allowed_by_robots.return_value = True
        http.get_text.side_effect = [SAMPLE_RSS_XML, SAMPLE_ARTICLE_HTML]

        extractor = RssFactCheckExtractor(
            http_client=http,
            feed=LES_DECODEURS_FEED,
            enrich_missing_images=True,
        )

        raw_xml = extractor.connect()
        raw_items = extractor.parse(raw_xml, max_items=10)
        assert len(raw_items) == 2

        # Premier item : media:content + img inline HTML
        first = extractor.clean(raw_items[0], pii_hash_salt="unit-test-salt")
        assert first.source == "rss_les_decodeurs"
        assert first.source_type == "rss_html"
        assert "taxe climatique" in first.title
        assert first.text == "Voici le fact-check complet."
        assert first.published_at == "2026-12-01T09:00:00+00:00"
        assert first.author_hash is not None
        assert "marie" not in first.author_hash
        assert [img.url for img in first.images] == [
            "https://img.lemde.fr/hero.jpg",
            "https://img.lemde.fr/inline.jpg",
        ]

        # Deuxième item : enrichi via meta og:image de la page HTML
        second = extractor.clean(raw_items[1], pii_hash_salt="unit-test-salt")
        assert [img.url for img in second.images] == ["https://img.lemde.fr/og_fallback.png"]

    def test_connect_respects_robots_disallow(self) -> None:
        http = MagicMock(spec=SecureHttpClient)
        http.is_allowed_by_robots.return_value = False

        extractor = RssFactCheckExtractor(http_client=http, feed=LES_DECODEURS_FEED)
        with pytest.raises(PermissionError):
            extractor.connect()
        http.get_text.assert_not_called()

    def test_parse_respects_max_items_limit(self) -> None:
        http = MagicMock(spec=SecureHttpClient)
        extractor = RssFactCheckExtractor(
            http_client=http,
            feed=LES_DECODEURS_FEED,
            enrich_missing_images=False,
        )
        items = extractor.parse(SAMPLE_RSS_XML, max_items=1)
        assert len(items) == 1


class TestNewsDataExtractor:
    """Vérifie la gestion sécurisée de la clé API, les quotas et le parsing JSON NewsData.io."""

    def test_raises_configuration_error_when_api_key_missing(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("NEWSDATA_API_KEY", raising=False)
        http = MagicMock(spec=SecureHttpClient)
        with pytest.raises(ConfigurationError):
            NewsDataExtractor(http_client=http, language="fr")

    def test_connect_parse_clean_extracts_multimodal_records(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("NEWSDATA_API_KEY", "pub_fake_key_for_unit_test")
        http = MagicMock(spec=SecureHttpClient)
        http.get_json.return_value = SAMPLE_NEWSDATA_JSON

        extractor = NewsDataExtractor(
            http_client=http,
            language="fr",
            query="désinformation",
            max_page_size=10,
        )
        payload = extractor.connect()
        raw_items = extractor.parse(payload, max_items=5)
        assert len(raw_items) == 2

        first = extractor.clean(raw_items[0], pii_hash_salt="unit-test-salt")
        assert first.source == "newsdata_api"
        assert first.source_type == "api_json"
        assert first.title == "Analyse d'une vidéo virale"
        assert first.text == "Résumé de la vérification multimodale."
        assert first.published_at == "2026-12-03T14:15:00+00:00"
        assert first.author_hash is not None
        assert first.label == "unlabeled_news"
        assert [img.url for img in first.images] == ["https://cdn.example-news.fr/thumb.webp"]

        # Vérifie que la clé API et les paramètres validés ont bien été passés à get_json
        _, kwargs = http.get_json.call_args
        assert kwargs["allowed_domains"] == ("newsdata.io",)
        assert kwargs["params"]["language"] == "fr"
        assert kwargs["params"]["q"] == "désinformation"
        assert kwargs["params"]["apikey"] == "pub_fake_key_for_unit_test"

    def test_connect_raises_on_api_error_status(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("NEWSDATA_API_KEY", "pub_fake_key_for_unit_test")
        http = MagicMock(spec=SecureHttpClient)
        http.get_json.return_value = {
            "status": "error",
            "results": {"code": "RateLimitExceeded", "message": "Quota reached"},
        }
        extractor = NewsDataExtractor(http_client=http, language="fr")
        with pytest.raises(RuntimeError, match="NewsData"):
            extractor.connect()
