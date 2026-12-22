"""Tests unitaires hors-ligne pour le client HTTP sécurisé et la vérification d'images."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import pytest
import requests

from data_extractor.domain.models import ImageAsset
from data_extractor.domain.validators import ValidationError
from data_extractor.infrastructure.http_client import (
    HttpClientError,
    SecureHttpClient,
)


def _mock_response(
    *,
    status_code: int = 200,
    headers: dict[str, str] | None = None,
    text: str = "",
    json_data: object | None = None,
    chunks: list[bytes] | None = None,
) -> MagicMock:
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.headers = headers or {}
    resp.text = text
    resp.json.return_value = json_data if json_data is not None else {}
    resp.iter_content.return_value = iter(chunks or [])
    resp.__enter__.return_value = resp
    resp.__exit__.return_value = False
    if status_code >= 400:
        resp.raise_for_status.side_effect = requests.HTTPError(f"HTTP {status_code}")
    else:
        resp.raise_for_status.return_value = None
    return resp


class TestSecureHttpClient:
    """Vérifie la sécurité réseau, le rate limiting, robots.txt et la gestion des images."""

    def test_rejects_non_https_or_private_ip_before_network_call(self) -> None:
        session = MagicMock(spec=requests.Session)
        client = SecureHttpClient(session=session, rate_limit_delay_s=0.0)

        with pytest.raises(ValidationError):
            client.get_text("http://example.com/feed.xml")
        with pytest.raises(ValidationError):
            client.get_json("https://127.0.0.1/api")

        session.get.assert_not_called()

    def test_get_json_returns_parsed_dict_and_enforces_domain_allowlist(self) -> None:
        session = MagicMock(spec=requests.Session)
        session.get.return_value = _mock_response(
            status_code=200,
            headers={"Content-Type": "application/json"},
            json_data={"status": "success", "results": [{"title": "Test"}]},
        )
        client = SecureHttpClient(session=session, rate_limit_delay_s=0.0)

        data = client.get_json(
            "https://newsdata.io/api/1/latest",
            params={"language": "fr"},
            allowed_domains=("newsdata.io",),
        )
        assert data["status"] == "success"
        session.get.assert_called_once()

    def test_rate_limiting_sleeps_between_consecutive_calls_to_same_domain(self) -> None:
        session = MagicMock(spec=requests.Session)
        session.get.return_value = _mock_response(status_code=200, text="<rss/>")

        clock_values = iter([100.0, 100.2, 101.0])
        sleep_calls: list[float] = []

        client = SecureHttpClient(
            session=session,
            rate_limit_delay_s=1.0,
            clock_fn=lambda: next(clock_values),
            sleep_fn=sleep_calls.append,
        )

        client.get_text("https://www.lemonde.fr/a.xml")
        client.get_text("https://www.lemonde.fr/b.xml")

        assert len(sleep_calls) == 1
        assert pytest.approx(sleep_calls[0], abs=0.01) == 0.8

    def test_check_image_url_valid_head_response(self) -> None:
        session = MagicMock(spec=requests.Session)
        session.head.return_value = _mock_response(
            status_code=200,
            headers={"Content-Type": "image/jpeg", "Content-Length": "45000"},
        )
        client = SecureHttpClient(session=session, rate_limit_delay_s=0.0)

        asset = client.check_image_url("https://img.lemonde.fr/photo.jpg")
        assert asset.accessible is True
        assert asset.status_code == 200
        assert asset.content_type == "image/jpeg"
        assert asset.content_length == 45000
        assert asset.error is None

    def test_check_image_url_falls_back_to_stream_get_on_405(self) -> None:
        session = MagicMock(spec=requests.Session)
        session.head.return_value = _mock_response(status_code=405)
        session.get.return_value = _mock_response(
            status_code=200,
            headers={"Content-Type": "image/webp", "Content-Length": "12000"},
        )
        client = SecureHttpClient(session=session, rate_limit_delay_s=0.0)

        asset = client.check_image_url("https://cdn.afp.com/photo.webp")
        assert asset.accessible is True
        assert asset.content_type == "image/webp"
        session.get.assert_called_once()

    def test_check_image_url_rejects_non_image_mime_and_oversized(self) -> None:
        session = MagicMock(spec=requests.Session)
        session.head.return_value = _mock_response(
            status_code=200,
            headers={"Content-Type": "text/html", "Content-Length": "500"},
        )
        client = SecureHttpClient(session=session, rate_limit_delay_s=0.0, max_image_bytes=1024)

        html_asset = client.check_image_url("https://example.com/not-an-image")
        assert html_asset.accessible is False
        assert html_asset.error is not None

        session.head.return_value = _mock_response(
            status_code=200,
            headers={"Content-Type": "image/png", "Content-Length": "5000"},
        )
        big_asset = client.check_image_url("https://example.com/huge.png")
        assert big_asset.accessible is False
        assert "taille" in (big_asset.error or "").lower()

    def test_check_image_url_handles_network_error_gracefully(self) -> None:
        session = MagicMock(spec=requests.Session)
        session.head.side_effect = requests.Timeout("timed out")
        client = SecureHttpClient(session=session, rate_limit_delay_s=0.0)

        asset = client.check_image_url("https://example.com/slow.jpg")
        assert asset.accessible is False
        assert asset.error is not None

    def test_download_image_saves_file_safely_and_enforces_size_limit(self, tmp_path: Path) -> None:
        session = MagicMock(spec=requests.Session)
        session.get.return_value = _mock_response(
            status_code=200,
            headers={"Content-Type": "image/png", "Content-Length": "12"},
            chunks=[b"\x89PNG\r\n", b"\x1a\nDATA"],
        )
        client = SecureHttpClient(session=session, rate_limit_delay_s=0.0, max_image_bytes=100)
        asset = ImageAsset(
            url="https://img.example.com/pic.png",
            accessible=True,
            status_code=200,
            content_type="image/png",
        )

        saved = client.download_image(asset, dest_dir=tmp_path, filename_stem="rec_001")
        assert saved.local_path is not None
        downloaded_file = Path(saved.local_path)
        assert downloaded_file.exists()
        assert downloaded_file.suffix == ".png"
        assert downloaded_file.read_bytes() == b"\x89PNG\r\n\x1a\nDATA"

    def test_download_image_aborts_if_stream_exceeds_max_bytes(self, tmp_path: Path) -> None:
        session = MagicMock(spec=requests.Session)
        session.get.return_value = _mock_response(
            status_code=200,
            headers={"Content-Type": "image/jpeg"},
            chunks=[b"A" * 60, b"B" * 60],
        )
        client = SecureHttpClient(session=session, rate_limit_delay_s=0.0, max_image_bytes=100)
        asset = ImageAsset(
            url="https://img.example.com/bomb.jpg",
            accessible=True,
            status_code=200,
            content_type="image/jpeg",
        )

        result = client.download_image(asset, dest_dir=tmp_path, filename_stem="rec_002")
        assert result.local_path is None
        assert result.error is not None
        assert not (tmp_path / "rec_002.jpg").exists()

    def test_robots_txt_respects_disallow_rules(self) -> None:
        session = MagicMock(spec=requests.Session)
        session.get.return_value = _mock_response(
            status_code=200,
            text="User-agent: *\nDisallow: /private/\nAllow: /les-decodeurs/\n",
        )
        client = SecureHttpClient(session=session, rate_limit_delay_s=0.0)

        assert client.is_allowed_by_robots("https://www.lemonde.fr/les-decodeurs/article") is True
        assert client.is_allowed_by_robots("https://www.lemonde.fr/private/secret") is False
        # robots.txt doit être mis en cache (un seul appel réseau pour le domaine)
        assert session.get.call_count == 1

    def test_get_text_raises_http_client_error_on_request_exception(self) -> None:
        session = MagicMock(spec=requests.Session)
        session.get.side_effect = requests.ConnectionError("dns failure")
        client = SecureHttpClient(session=session, rate_limit_delay_s=0.0)

        with pytest.raises(HttpClientError):
            client.get_text("https://www.lemonde.fr/rss.xml")

    def test_check_image_url_blocks_ssrf_redirect_and_follows_safe_https_redirect(self) -> None:
        session = MagicMock(spec=requests.Session)
        # Redirection malveillante vers une IP interne -> bloquée
        session.head.return_value = _mock_response(
            status_code=302,
            headers={"Location": "http://127.0.0.1/internal.jpg"},
        )
        client = SecureHttpClient(session=session, rate_limit_delay_s=0.0)

        blocked = client.check_image_url("https://cdn.example.com/start.jpg")
        assert blocked.accessible is False
        assert blocked.error is not None
        assert session.head.call_count == 1

        # Redirection légitime vers HTTPS public -> suivie et validée
        session.head.reset_mock()
        session.head.side_effect = [
            _mock_response(
                status_code=302,
                headers={"Location": "https://images.example.com/final.png"},
            ),
            _mock_response(
                status_code=200,
                headers={"Content-Type": "image/png", "Content-Length": "4096"},
            ),
        ]
        ok = client.check_image_url("https://cdn.example.com/redirect.png")
        assert ok.accessible is True
        assert ok.url == "https://images.example.com/final.png"
        assert ok.content_type == "image/png"
