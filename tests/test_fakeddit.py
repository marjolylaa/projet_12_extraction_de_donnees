"""Tests unitaires et d'intégration hors-ligne pour Fakeddit (domaine, extracteur, transformation, CLI)."""

from __future__ import annotations

import csv
from pathlib import Path

import pytest

from data_extractor.application.transform_pipeline import TransformationPipeline
from data_extractor.cli import build_parser, main as extract_main
from data_extractor.domain.cleaner import normalize_datetime
from data_extractor.domain.transform_models import TransformConfig
from data_extractor.domain.transformers import mappe_label
from data_extractor.domain.validators import ValidationError, normalize_to_public_https_url
from data_extractor.infrastructure.extractors.base import ConfigurationError
from data_extractor.infrastructure.extractors.fakeddit_dataset import (
    FakedditExtractor,
)
from data_extractor.infrastructure.storage import save_records_json


def _write_synthetic_fakeddit_tsv(path: Path, rows: list[dict[str, str]]) -> Path:
    fieldnames = [
        "author",
        "clean_title",
        "created_utc",
        "domain",
        "hasImage",
        "id",
        "image_url",
        "linked_submission_id",
        "num_comments",
        "score",
        "subreddit",
        "title",
        "upvote_ratio",
        "2_way_label",
        "3_way_label",
        "6_way_label",
    ]
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames, delimiter="\t")
        writer.writeheader()
        for row in rows:
            full_row = {col: row.get(col, "") for col in fieldnames}
            writer.writerow(full_row)
    return path


def _make_sample_rows() -> list[dict[str, str]]:
    """Construit 12 lignes synthétiques (6 fake + 6 real + 2 lignes invalides filtrées)."""
    rows: list[dict[str, str]] = []
    for idx in range(1, 7):
        rows.append(
            {
                "id": f"fake{idx:02d}",
                "author": f"reddit_user_fake_{idx}",
                "title": f"Fake viral photo claim number {idx}",
                "clean_title": f"fake viral photo claim number {idx}",
                "created_utc": "1553874200.0",
                "domain": "i.redd.it",
                "hasImage": "True",
                "image_url": f"http://i.redd.it/fake_{idx}.jpg",  # HTTP promu en HTTPS
                "subreddit": "photoshopbattles",
                "2_way_label": "0",
                "3_way_label": "2",
                "6_way_label": str(((idx - 1) % 5) + 1),  # classes 1..5
            }
        )
        rows.append(
            {
                "id": f"real{idx:02d}",
                "author": f"reddit_user_real_{idx}",
                "title": f"Verified news photograph report {idx}",
                "clean_title": f"verified news photograph report {idx}",
                "created_utc": "1553960600",
                "domain": "i.imgur.com",
                "hasImage": "True",
                "image_url": f"https://i.imgur.com/real_{idx}.png",
                "subreddit": "mildlyinteresting",
                "2_way_label": "1",
                "3_way_label": "0",
                "6_way_label": "0",
            }
        )
    # Ligne sans image -> doit être ignorée
    rows.append(
        {
            "id": "noimg01",
            "author": "anon",
            "title": "Post without image",
            "clean_title": "post without image",
            "created_utc": "1553874200.0",
            "hasImage": "False",
            "image_url": "",
            "2_way_label": "0",
            "6_way_label": "4",
        }
    )
    # Ligne avec IP privée SSRF -> doit être ignorée
    rows.append(
        {
            "id": "ssrf01",
            "author": "attacker",
            "title": "Internal address attempt",
            "clean_title": "internal address attempt",
            "created_utc": "1553874200.0",
            "hasImage": "True",
            "image_url": "http://127.0.0.1/secret.jpg",
            "2_way_label": "0",
            "6_way_label": "5",
        }
    )
    return rows


class TestDomainExtensions:
    """Vérifie la promotion HTTPS sécurisée, les timestamps UNIX et le mapping labels Fakeddit."""

    def test_normalize_to_public_https_url_promotes_http_and_blocks_ssrf(self) -> None:
        assert (
            normalize_to_public_https_url("http://i.redd.it/sample.jpg")
            == "https://i.redd.it/sample.jpg"
        )
        assert (
            normalize_to_public_https_url("https://i.imgur.com/pic.png")
            == "https://i.imgur.com/pic.png"
        )
        with pytest.raises(ValidationError):
            normalize_to_public_https_url("http://127.0.0.1/internal.jpg")
        with pytest.raises(ValidationError):
            normalize_to_public_https_url("ftp://example.com/pic.jpg")
        with pytest.raises(ValidationError):
            normalize_to_public_https_url("")

    def test_normalize_datetime_supports_unix_timestamps(self) -> None:
        assert normalize_datetime("1553874200.0") == "2019-03-29T15:43:20+00:00"
        assert normalize_datetime("1553874200") == "2019-03-29T15:43:20+00:00"

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("fakeddit_fake", "desinformation"),
            ("fakeddit_fake:manipulated_content", "desinformation"),
            ("fakeddit_fake:satire", "desinformation"),
            ("fakeddit_real", "fiable"),
            ("fakeddit_real:true", "fiable"),
            ("fake", "desinformation"),
            ("real", "fiable"),
        ],
    )
    def test_mappe_label_fakeddit(self, raw: str, expected: str) -> None:
        assert mappe_label(raw) == expected


class TestFakedditExtractor:
    """Vérifie streaming TSV, Reservoir Sampling stratifié 50/50, reproductibilité et RGPD."""

    def test_raises_configuration_error_when_tsv_missing(self, tmp_path: Path) -> None:
        extractor = FakedditExtractor(dataset_dir=tmp_path, split="validate")
        with pytest.raises(ConfigurationError):
            extractor.connect()

    def test_rejects_unknown_split_name(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="Split Fakeddit non autorisé"):
            FakedditExtractor(dataset_dir=tmp_path, split="../etc/passwd")

    def test_stratified_reservoir_sampling_is_balanced_and_reproducible(
        self, tmp_path: Path
    ) -> None:
        _write_synthetic_fakeddit_tsv(
            tmp_path / "multimodal_validate.tsv",
            _make_sample_rows(),
        )

        ext1 = FakedditExtractor(dataset_dir=tmp_path, split="validate", seed=42)
        ext2 = FakedditExtractor(dataset_dir=tmp_path, split="validate", seed=42)

        items1 = ext1.parse(ext1.connect(), max_items=6)
        items2 = ext2.parse(ext2.connect(), max_items=6)

        assert len(items1) == 6
        assert items1 == items2  # Reproductibilité stricte à graine fixe

        # Équilibre 50/50 : 3 fake + 3 real
        fake_items = [it for it in items1 if (it.label or "").startswith("fakeddit_fake")]
        real_items = [it for it in items1 if (it.label or "").startswith("fakeddit_real")]
        assert len(fake_items) == 3
        assert len(real_items) == 3

        # Vérifie promotion HTTPS, URL canonique Reddit, timestamp UNIX et hachage RGPD
        records = [ext1.clean(it, pii_hash_salt="test-salt") for it in items1]
        for rec in records:
            assert rec.source == "fakeddit_dataset"
            assert rec.source_type == "dataset_tsv"
            assert rec.url.startswith("https://www.reddit.com/comments/")
            assert rec.published_at is not None and rec.published_at.startswith("2019-03-")
            assert rec.author_hash is not None
            assert "reddit_user" not in rec.author_hash
            assert len(rec.images) == 1
            assert rec.images[0].url.startswith("https://")


class TestFakedditEndToEndTransformationAndCli:
    """Vérifie l'enchaînement FakedditExtractor -> TransformationPipeline et les options CLI."""

    def test_end_to_end_fakeddit_to_transformation_pipeline(self, tmp_path: Path) -> None:
        _write_synthetic_fakeddit_tsv(
            tmp_path / "fakeddit" / "multimodal_validate.tsv",
            _make_sample_rows(),
        )
        ext = FakedditExtractor(dataset_dir=tmp_path / "fakeddit", split="validate", seed=42)
        raw_items = ext.parse(ext.connect(), max_items=4)

        # Simule la validation positive des images issue de l'étape 2
        cleaned = []
        for it in raw_items:
            rec = ext.clean(it, pii_hash_salt="test-salt")
            from dataclasses import replace

            from data_extractor.domain.models import ImageAsset

            verified_img = ImageAsset(
                url=rec.images[0].url,
                accessible=True,
                status_code=200,
                content_type="image/jpeg",
                content_length=15000,
            )
            cleaned.append(replace(rec, images=(verified_img,)))

        raw_json = save_records_json(cleaned, [], tmp_path / "raw" / "dataset.json")

        pipeline = TransformationPipeline(
            input_path=raw_json,
            output_dir=tmp_path / "processed",
            config=TransformConfig(min_text_words=3, only_multimodal=True),
        )
        result = pipeline.run()

        assert len(result.records) == 4
        assert result.report.multimodaux_complets == 4
        assert result.report.repartition_labels == {"desinformation": 2, "fiable": 2}
        assert all(rec.annee_publication == 2019 for rec in result.records)

    def test_cli_accepts_fakeddit_arguments_and_fails_cleanly_if_dir_missing(
        self, tmp_path: Path
    ) -> None:
        parser = build_parser()
        args = parser.parse_args(
            ["--sources", "fakeddit", "--fakeddit-split", "train", "--seed", "123"]
        )
        assert args.sources == ["fakeddit"]
        assert args.fakeddit_split == "train"
        assert args.seed == 123

        code = extract_main(
            [
                "--sources",
                "fakeddit",
                "--fakeddit-dir",
                str(tmp_path / "inexistant"),
                "--output-dir",
                str(tmp_path / "out"),
                "--log-file",
                str(tmp_path / "cli.log"),
            ]
        )
        assert code == 2
