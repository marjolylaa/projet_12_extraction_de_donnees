"""Extracteur streaming pour le dataset multimodal Fakeddit (TSV + Reservoir Sampling stratifié)."""

from __future__ import annotations

import csv
import logging
import random
from pathlib import Path
from typing import Any

from data_extractor.domain.validators import ValidationError, normalize_to_public_https_url
from data_extractor.infrastructure.extractors.base import (
    BaseExtractor,
    ConfigurationError,
    RawItem,
)

logger = logging.getLogger("data_extractor.extractors.fakeddit")

ALLOWED_FAKEDDIT_SPLITS: dict[str, str] = {
    "validate": "multimodal_validate.tsv",
    "train": "multimodal_train.tsv",
}

_SIX_WAY_LABELS: dict[str, str] = {
    "0": "true",
    "1": "satire",
    "2": "misleading_content",
    "3": "imposter_content",
    "4": "false_connection",
    "5": "manipulated_content",
}


def _reservoir_add(
    reservoir: list[RawItem],
    item: RawItem,
    seen_count: int,
    capacity: int,
    rng: random.Random,
) -> None:
    """Algorithme de Reservoir Sampling (Vitter) en mémoire O(capacity) et reproductible."""
    if capacity <= 0:
        return
    if len(reservoir) < capacity:
        reservoir.append(item)
        return
    slot = rng.randint(0, seen_count - 1)
    if slot < capacity:
        reservoir[slot] = item


def _build_fakeddit_label(two_way: str, six_way: str) -> str | None:
    """Construit un label explicite combinant classe binaire (2-way) et sous-classe (6-way)."""
    sub = _SIX_WAY_LABELS.get(six_way.strip())
    if two_way.strip() == "0":
        return f"fakeddit_fake:{sub}" if sub else "fakeddit_fake"
    if two_way.strip() == "1":
        return f"fakeddit_real:{sub}" if sub else "fakeddit_real"
    return None


class FakedditExtractor(BaseExtractor):
    """Lit un split TSV Fakeddit en streaming avec échantillonnage stratifié 50/50 reproductible."""

    source_name = "fakeddit_dataset"
    source_type = "dataset_tsv"

    def __init__(
        self,
        *,
        dataset_dir: Path = Path("data/Fakeddit"),
        split: str = "validate",
        seed: int = 42,
    ) -> None:
        if split not in ALLOWED_FAKEDDIT_SPLITS:
            raise ValueError(
                f"Split Fakeddit non autorisé : {split!r}. Valeurs acceptées : "
                f"{', '.join(sorted(ALLOWED_FAKEDDIT_SPLITS))}."
            )
        self._dataset_dir = dataset_dir
        self._split = split
        self._seed = seed
        self._tsv_path = dataset_dir / ALLOWED_FAKEDDIT_SPLITS[split]

    def connect(self) -> Path:
        """Vérifie la présence et l'accessibilité du fichier TSV Fakeddit autorisé."""
        if not self._tsv_path.is_file():
            raise ConfigurationError(
                f"Fichier Fakeddit introuvable : {self._tsv_path}. "
                "Vérifiez --fakeddit-dir et --fakeddit-split."
            )
        logger.info("Connexion au dataset local Fakeddit (%s : %s)", self._split, self._tsv_path)
        return self._tsv_path

    def parse(self, raw_payload: Any, *, max_items: int = 20) -> list[RawItem]:
        """Parcourt le TSV en streaming : 0 = tout le split, >0 = Reservoir Sampling 50/50."""
        if not isinstance(raw_payload, Path):
            raise TypeError("Le payload Fakeddit doit être un objet Path vers le fichier TSV.")

        unlimited = max_items == 0
        limit = max(0, max_items)
        cap_fake = limit // 2
        cap_real = limit - cap_fake
        rng = random.Random(self._seed)

        fake_reservoir: list[RawItem] = []
        real_reservoir: list[RawItem] = []
        seen_fake = 0
        seen_real = 0
        skipped = 0

        with raw_payload.open("r", encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh, delimiter="\t")
            for row in reader:
                if str(row.get("hasImage") or "").strip().lower() != "true":
                    skipped += 1
                    continue

                raw_id = str(row.get("id") or "").strip()
                title = str(row.get("title") or row.get("clean_title") or "").strip()
                clean_title = str(row.get("clean_title") or title).strip()
                raw_img_url = str(row.get("image_url") or "").strip()
                two_way = str(row.get("2_way_label") or "").strip()
                six_way = str(row.get("6_way_label") or "").strip()

                if not raw_id or not title or not raw_img_url:
                    skipped += 1
                    continue

                try:
                    safe_img_url = normalize_to_public_https_url(raw_img_url)
                except ValidationError:
                    skipped += 1
                    continue

                label = _build_fakeddit_label(two_way, six_way)
                if label is None:
                    skipped += 1
                    continue

                author_raw = str(row.get("author") or "").strip() or None
                created_raw = str(row.get("created_utc") or "").strip() or None

                item = RawItem(
                    title=title,
                    raw_text=clean_title,
                    url=f"https://www.reddit.com/comments/{raw_id}",
                    published_raw=created_raw,
                    language="en",
                    author=author_raw,
                    label=label,
                    image_urls=(safe_img_url,),
                )

                if two_way == "0":
                    seen_fake += 1
                    if unlimited:
                        fake_reservoir.append(item)
                    else:
                        _reservoir_add(fake_reservoir, item, seen_fake, cap_fake, rng)
                elif two_way == "1":
                    seen_real += 1
                    if unlimited:
                        real_reservoir.append(item)
                    else:
                        _reservoir_add(real_reservoir, item, seen_real, cap_real, rng)

        combined = fake_reservoir + real_reservoir
        logger.info(
            "Parsing Fakeddit (%s) terminé : %d retenus (%d fake, %d real) sur %d valides "
            "(%d ignorés, seed=%d)",
            self._split,
            len(combined),
            len(fake_reservoir),
            len(real_reservoir),
            seen_fake + seen_real,
            skipped,
            self._seed,
        )
        return combined
