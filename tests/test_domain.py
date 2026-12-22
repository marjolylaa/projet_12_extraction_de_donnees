"""Tests unitaires pour la couche domaine (modèles, validation, nettoyage) et les logs sécurisés."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from pathlib import Path

import pytest

from data_extractor.domain.cleaner import (
    clean_html_text,
    hash_pii,
    normalize_datetime,
    sanitize_csv_cell,
)
from data_extractor.domain.models import (
    ImageAsset,
    MultimodalRecord,
)
from data_extractor.domain.validators import (
    ALLOWED_IMAGE_MIME_TYPES,
    ValidationError,
    validate_cli_query,
    validate_image_content_type,
    validate_language_code,
    validate_public_https_url,
)
from data_extractor.infrastructure.logging_config import (
    SensitiveDataFilter,
    configure_logging,
)


class TestValidators:
    """Vérifie la validation stricte par allowlist et la protection anti-SSRF."""

    def test_valid_https_url_passes(self) -> None:
        url = "https://www.lemonde.fr/les-decodeurs/rss_full.xml"
        assert validate_public_https_url(url) == url

    @pytest.mark.parametrize(
        "bad_url",
        [
            "http://www.lemonde.fr/article",  # HTTP non chiffré interdit
            "file:///tmp/local.txt",
            "ftp://example.com/img.jpg",
            "https://localhost/admin",
            "https://127.0.0.1/secret",
            "https://169.254.169.254/latest/meta-data/",  # Cloud metadata SSRF
            "https://10.0.0.5/internal",
            "https://192.168.1.10/router",
            "https://172.16.0.1/private",
            "https://[::1]/loopback",
            "",
            "not-a-url",
        ],
    )
    def test_unsafe_or_non_https_urls_are_rejected(self, bad_url: str) -> None:
        with pytest.raises(ValidationError):
            validate_public_https_url(bad_url)

    def test_domain_allowlist_enforced_when_provided(self) -> None:
        allowlist = ("lemonde.fr", "afp.com")
        assert (
            validate_public_https_url(
                "https://factuel.afp.com/doc.jpg",
                allowed_domains=allowlist,
            )
            == "https://factuel.afp.com/doc.jpg"
        )
        with pytest.raises(ValidationError):
            validate_public_https_url(
                "https://evil-afp.com/payload.jpg",
                allowed_domains=allowlist,
            )

    def test_validate_image_content_type(self) -> None:
        assert "image/jpeg" in ALLOWED_IMAGE_MIME_TYPES
        assert validate_image_content_type("image/jpeg; charset=utf-8") == "image/jpeg"
        assert validate_image_content_type("IMAGE/PNG") == "image/png"
        assert validate_image_content_type("image/webp") == "image/webp"
        assert validate_image_content_type("text/html") is None
        assert validate_image_content_type("image/svg+xml") is None  # SVG exclu (risque XSS)
        assert validate_image_content_type(None) is None

    def test_validate_cli_query_allowlist(self) -> None:
        assert validate_cli_query("désinformation climat 2026") == "désinformation climat 2026"
        assert validate_cli_query("  fact-checking  ") == "fact-checking"
        with pytest.raises(ValidationError):
            validate_cli_query("test; invalid_token")
        with pytest.raises(ValidationError):
            validate_cli_query("<b>balise interdite</b>")

    def test_validate_language_code(self) -> None:
        assert validate_language_code("fr") == "fr"
        assert validate_language_code("EN") == "en"
        with pytest.raises(ValidationError):
            validate_language_code("french")
        with pytest.raises(ValidationError):
            validate_language_code("fr;invalid")


class TestCleaner:
    """Vérifie le nettoyage texte/HTML, le hachage PII et la protection CSV."""

    def test_clean_html_text_strips_tags_scripts_and_normalizes_whitespace(self) -> None:
        raw = (
            "<p>Bonjour   <strong>le monde</strong>&nbsp;!</p>"
            "<script>var x = 1;</script><style>body{color:red}</style>"
            "\n\t  Nouvelle   ligne. "
        )
        assert clean_html_text(raw) == "Bonjour le monde ! Nouvelle ligne."

    def test_clean_html_text_handles_empty_or_none(self) -> None:
        assert clean_html_text(None) == ""
        assert clean_html_text("   ") == ""

    def test_normalize_datetime_parses_rfc2822_and_iso(self) -> None:
        rfc = "Mon, 01 Dec 2026 14:30:00 +0100"
        assert normalize_datetime(rfc) == "2026-12-01T13:30:00+00:00"

        iso = "2026-12-01 10:00:00"
        assert normalize_datetime(iso) == "2026-12-01T10:00:00+00:00"

        assert normalize_datetime("date-invalide") is None
        assert normalize_datetime(None) is None

    def test_hash_pii_is_deterministic_and_salted(self) -> None:
        h1 = hash_pii("jean.dupont@example.com", salt="secret-salt")
        h2 = hash_pii("JEAN.DUPONT@example.com ", salt="secret-salt")
        h3 = hash_pii("jean.dupont@example.com", salt="other-salt")

        assert h1 is not None
        assert len(h1) == 64
        assert h1 == h2
        assert h1 != h3
        assert "jean" not in h1
        assert hash_pii("", salt="secret-salt") is None
        assert hash_pii(None, salt="secret-salt") is None

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("=SUM(A1:A2)", "'=SUM(A1:A2)"),
            ("+1+2", "'+1+2"),
            ("-1+1", "'-1+1"),
            ("@SUM(A1:A2)", "'@SUM(A1:A2)"),
            ("Texte normal", "Texte normal"),
        ],
    )
    def test_sanitize_csv_cell_prevents_formula_injection(self, raw: str, expected: str) -> None:
        assert sanitize_csv_cell(raw) == expected


class TestModels:
    """Vérifie la sérialisation propre des enregistrements multimodaux."""

    def test_multimodal_record_to_dict_and_flat_csv(self) -> None:
        img = ImageAsset(
            url="https://img.lemonde.fr/photo.jpg",
            accessible=True,
            status_code=200,
            content_type="image/jpeg",
            content_length=12345,
            local_path="data/images/abc.jpg",
        )
        record = MultimodalRecord(
            record_id="abc123",
            source="rss_les_decodeurs",
            source_type="rss_html",
            title="Vérification d'une rumeur virale",
            text="Contenu nettoyé de l'article.",
            url="https://www.lemonde.fr/les-decodeurs/article/test.html",
            published_at="2026-12-01T12:00:00+00:00",
            language="fr",
            author_hash="deadbeef",
            label="fact_check",
            images=(img,),
            extracted_at=datetime(2026, 12, 6, 18, 0, tzinfo=timezone.utc).isoformat(),
        )

        as_dict = record.to_dict()
        assert as_dict["record_id"] == "abc123"
        assert len(as_dict["images"]) == 1
        assert as_dict["images"][0]["content_type"] == "image/jpeg"

        flat = record.to_flat_csv_row()
        assert flat["image_url"] == "https://img.lemonde.fr/photo.jpg"
        assert flat["image_accessible"] == "True"
        assert flat["image_content_type"] == "image/jpeg"
        assert flat["image_count"] == "1"


class TestLoggingSecurity:
    """Vérifie que les secrets et PII sont masqués avant écriture dans les logs."""

    def test_sensitive_data_filter_redacts_secrets_and_emails(self) -> None:
        filt = SensitiveDataFilter()
        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname=__file__,
            lineno=1,
            msg=(
                "GET https://newsdata.io/api/1/latest?apikey=pub_1234567890abcdef&q=test "
                "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.abc.def "
                "contact=alice.martin@example.org"
            ),
            args=(),
            exc_info=None,
        )

        assert filt.filter(record) is True
        formatted = record.getMessage()
        assert "pub_1234567890abcdef" not in formatted
        assert "eyJhbGciOiJIUzI1NiJ9" not in formatted
        assert "alice.martin@example.org" not in formatted
        assert "[REDACTED]" in formatted

    def test_configure_logging_attaches_filter_without_error(self, tmp_path: Path) -> None:
        log_file = tmp_path / "pipeline.log"
        logger = configure_logging(level="INFO", log_file=log_file)
        logger.info("Test log avec apikey=SECRET_KEY_12345")
        for handler in logger.handlers:
            handler.flush()
        content = log_file.read_text(encoding="utf-8")
        assert "SECRET_KEY_12345" not in content
        assert "[REDACTED]" in content
