"""Tests d'intégration hors-ligne pour le stockage JSON/CSV, le pipeline et la CLI."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from data_extractor.application.pipeline import MultimodalExtractionPipeline
from data_extractor.cli import build_parser, load_dotenv_file, main
from data_extractor.domain.models import (
    ExtractionConfig,
    ImageAsset,
    MultimodalRecord,
    SourceSummary,
)
from data_extractor.infrastructure.extractors.base import BaseExtractor, RawItem
from data_extractor.infrastructure.http_client import SecureHttpClient
from data_extractor.infrastructure.storage import (
    CSV_FIELDNAMES,
    save_records_csv,
    save_records_json,
)


class _StubExtractor(BaseExtractor):
    """Extracteur factice pour tester l'orchestration hors-ligne."""

    source_type = "stub"

    def __init__(self, source_name: str, items: list[RawItem], fail: bool = False) -> None:
        self.source_name = source_name
        self._items = items
        self._fail = fail

    def connect(self) -> list[RawItem]:
        if self._fail:
            raise RuntimeError("Panne réseau simulée")
        return self._items

    def parse(self, raw_payload: object, *, max_items: int = 20) -> list[RawItem]:
        assert isinstance(raw_payload, list)
        return raw_payload[:max_items]


class TestStorage:
    """Vérifie la cohérence des sauvegardes JSON et CSV et la sécurité des cellules."""

    def test_save_json_and_csv_roundtrip(self, tmp_path: Path) -> None:
        rec = MultimodalRecord(
            record_id="id001",
            source="rss_les_decodeurs",
            source_type="rss_html",
            title="=Formule suspecte",
            text="Contenu vérifié.",
            url="https://www.lemonde.fr/les-decodeurs/a.html",
            published_at="2026-12-01T10:00:00+00:00",
            language="fr",
            author_hash="abc123",
            label="fact_check",
            images=(
                ImageAsset(
                    url="https://img.lemde.fr/a.jpg",
                    accessible=True,
                    status_code=200,
                    content_type="image/jpeg",
                    content_length=2048,
                ),
            ),
            extracted_at="2026-12-06T19:00:00+00:00",
        )
        summary = SourceSummary(source="rss_les_decodeurs", fetched=1, saved=1, accessible_images=1)

        json_path = save_records_json([rec], [summary], tmp_path / "dataset.json")
        csv_path = save_records_csv([rec], tmp_path / "dataset.csv")

        loaded_json = json.loads(json_path.read_text(encoding="utf-8"))
        assert loaded_json["schema_version"] == "1.0"
        assert loaded_json["total_records"] == 1
        assert loaded_json["records"][0]["record_id"] == "id001"
        assert loaded_json["sources_summary"][0]["accessible_images"] == 1

        with csv_path.open("r", encoding="utf-8", newline="") as fh:
            rows = list(csv.DictReader(fh))
        assert len(rows) == 1
        assert tuple(rows[0].keys()) == CSV_FIELDNAMES
        assert rows[0]["title"] == "'=Formule suspecte"
        assert rows[0]["image_accessible"] == "True"


class TestPipeline:
    """Vérifie la tolérance aux pannes, la vérification d'images, le filtrage et le téléchargement."""

    def test_pipeline_isolates_source_failures_and_verifies_and_downloads_images(
        self, tmp_path: Path
    ) -> None:
        failing_extractor = _StubExtractor("failing_src", [], fail=True)
        good_extractor = _StubExtractor(
            "good_src",
            [
                RawItem(
                    title="Article avec image valide",
                    raw_text="<p>Texte multimodal</p>",
                    url="https://example.org/ok",
                    image_urls=("https://cdn.example.org/ok.jpg",),
                    language="fr",
                    label="fact_check",
                ),
                RawItem(
                    title="Article image cassée",
                    raw_text="<p>Texte sans image valide</p>",
                    url="https://example.org/broken",
                    image_urls=("https://cdn.example.org/404.jpg",),
                    language="fr",
                    label="fact_check",
                ),
            ],
        )

        http = MagicMock(spec=SecureHttpClient)

        def _fake_check(url: str) -> ImageAsset:
            if "ok.jpg" in url:
                return ImageAsset(
                    url=url,
                    accessible=True,
                    status_code=200,
                    content_type="image/jpeg",
                    content_length=1000,
                )
            return ImageAsset(url=url, accessible=False, status_code=404, error="404")

        def _fake_download(
            asset: ImageAsset, *, dest_dir: Path, filename_stem: str
        ) -> ImageAsset:
            return ImageAsset(
                url=asset.url,
                accessible=True,
                status_code=200,
                content_type=asset.content_type,
                content_length=asset.content_length,
                local_path=str(dest_dir / f"{filename_stem}.jpg"),
            )

        http.check_image_url.side_effect = _fake_check
        http.download_image.side_effect = _fake_download

        config = ExtractionConfig(
            sources=("failing_src", "good_src"),
            output_dir=tmp_path,
            download_images=True,
            only_with_accessible_image=True,
        )

        pipeline = MultimodalExtractionPipeline(
            extractors=[failing_extractor, good_extractor],
            http_client=http,
            config=config,
        )
        result = pipeline.run()

        # La panne de failing_src ne bloque pas good_src
        assert len(result.summaries) == 2
        assert result.summaries[0].errors
        assert result.summaries[1].fetched == 2
        assert result.summaries[1].saved == 1
        assert result.summaries[1].downloaded_images == 1

        # Seul l'article avec image accessible est conservé
        assert len(result.records) == 1
        assert result.records[0].images[0].local_path is not None
        assert result.json_path.exists()
        assert result.csv_path.exists()


class TestCli:
    """Vérifie le parsing CLI, la validation d'entrées et le chargement sécurisé de .env."""

    def test_load_dotenv_file_loads_only_unset_vars(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env_file = tmp_path / ".env"
        env_file.write_text(
            "# Commentaire\nNEWSDATA_API_KEY=from_file\nEXISTING_VAR=from_file\n",
            encoding="utf-8",
        )
        monkeypatch.delenv("NEWSDATA_API_KEY", raising=False)
        monkeypatch.setenv("EXISTING_VAR", "already_set")

        load_dotenv_file(env_file)
        import os

        assert os.environ.get("NEWSDATA_API_KEY") == "from_file"
        assert os.environ.get("EXISTING_VAR") == "already_set"

    def test_cli_rejects_invalid_language_or_query_with_exit_code_2(self, tmp_path: Path) -> None:
        log_file = tmp_path / "test.log"
        code_bad_lang = main(
            ["--output-dir", str(tmp_path), "--log-file", str(log_file), "--language", "french"]
        )
        assert code_bad_lang == 2

        code_bad_query = main(
            ["--output-dir", str(tmp_path), "--log-file", str(log_file), "--query", "bad;query"]
        )
        assert code_bad_query == 2

    def test_cli_parser_defaults_are_automated_friendly(self) -> None:
        parser = build_parser()
        args = parser.parse_args([])
        assert "rss_les_decodeurs" in args.sources
        assert args.download_images is False
        assert args.max_items == 20
