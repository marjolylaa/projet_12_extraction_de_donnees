"""Point d'entrée CLI automatisable (sans intervention manuelle) du pipeline d'extraction."""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Sequence
from pathlib import Path

from data_extractor.application.pipeline import MultimodalExtractionPipeline
from data_extractor.domain.exceptions import ConfigurationError, ValidationError
from data_extractor.domain.models import ExtractionConfig
from data_extractor.domain.validators import validate_cli_query, validate_language_code
from data_extractor.infrastructure.env import get_pii_hash_salt, load_dotenv_file
from data_extractor.infrastructure.extractors.fakeddit_dataset import ALLOWED_FAKEDDIT_SPLITS
from data_extractor.infrastructure.extractors.factory import (
    AVAILABLE_SOURCES,
    build_extractors,
)
from data_extractor.infrastructure.http_client import SecureHttpClient
from data_extractor.infrastructure.logging_config import configure_logging

__all__ = ["AVAILABLE_SOURCES", "build_parser", "load_dotenv_file", "main"]


def build_parser() -> argparse.ArgumentParser:
    """Construit le parser CLI organisé en groupes thématiques avec bornes strictes."""
    parser = argparse.ArgumentParser(
        prog="data-extractor",
        description="Extraction automatisée de données multimodales (texte + image).",
    )

    src_group = parser.add_argument_group("Sources & volume")
    src_group.add_argument(
        "--sources",
        nargs="+",
        choices=(*AVAILABLE_SOURCES, "all"),
        default=["rss_les_decodeurs", "rss_afp_factuel"],
        help="Sources à interroger (défaut : flux RSS fact-checking publics).",
    )
    src_group.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data/output"),
        help="Dossier de destination pour dataset.json, dataset.csv et images/.",
    )
    src_group.add_argument(
        "--max-items",
        type=int,
        default=20,
        help="Nombre maximal d'articles extraits par source (0 = illimité, ou 1 à 100 000).",
    )
    src_group.add_argument(
        "--language",
        type=str,
        default="fr",
        help="Code langue ISO 639-1 (ex: fr, en) utilisé par l'API NewsData.io.",
    )
    src_group.add_argument(
        "--query",
        type=str,
        default=None,
        help="Mot-clé de filtrage optionnel pour NewsData.io (allowlist alphanumérique).",
    )
    src_group.add_argument(
        "--newsdata-max-pages",
        type=int,
        default=1,
        help="Nombre maximal de pages NewsData.io à paginer (1 à 20 ; défaut 1).",
    )

    fakeddit_group = parser.add_argument_group("Dataset local Fakeddit")
    fakeddit_group.add_argument(
        "--fakeddit-dir",
        type=Path,
        default=Path("data/Fakeddit"),
        help="Dossier contenant les fichiers TSV locaux Fakeddit (défaut : data/Fakeddit).",
    )
    fakeddit_group.add_argument(
        "--fakeddit-split",
        choices=tuple(sorted(ALLOWED_FAKEDDIT_SPLITS)),
        default="validate",
        help="Split Fakeddit à échantillonner (défaut : validate).",
    )
    fakeddit_group.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Graine aléatoire fixe pour la reproductibilité de l'échantillonnage stratifié.",
    )

    img_group = parser.add_argument_group("Gestion des images & réseau")
    img_group.add_argument(
        "--download-images",
        action="store_true",
        help="Télécharge localement les images vérifiées dans <output-dir>/images/.",
    )
    img_group.add_argument(
        "--only-with-accessible-image",
        action="store_true",
        help="Ne conserve que les publications possédant au moins une image exploitable.",
    )
    img_group.add_argument(
        "--no-enrich-html",
        action="store_true",
        help="Désactive la récupération fallback og:image sur la page HTML des articles RSS.",
    )
    img_group.add_argument(
        "--skip-image-check",
        action="store_true",
        help="Valide les URLs d'images hors-ligne (HTTPS/extension) sans requête HTTP HEAD.",
    )
    img_group.add_argument(
        "--rate-limit",
        type=float,
        default=1.0,
        help="Délai minimal en secondes entre deux requêtes vers un même domaine.",
    )
    img_group.add_argument(
        "--timeout",
        type=float,
        default=10.0,
        help="Timeout HTTP en secondes.",
    )

    log_group = parser.add_argument_group("Journalisation")
    log_group.add_argument(
        "--log-level",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        default=os.environ.get("LOG_LEVEL", "INFO"),
        help="Niveau de verbosité des logs.",
    )
    log_group.add_argument(
        "--log-file",
        type=Path,
        default=Path("logs/extraction.log"),
        help="Chemin du fichier de logs d'audit.",
    )
    return parser


def _validate_args_to_config(args: argparse.Namespace) -> ExtractionConfig:
    if not 0 <= args.max_items <= 100_000:
        raise ValidationError("--max-items doit être compris entre 0 (illimité) et 100 000.")
    if not 1 <= args.newsdata_max_pages <= 20:
        raise ValidationError("--newsdata-max-pages doit être compris entre 1 et 20.")
    if args.rate_limit < 0 or args.timeout <= 0:
        raise ValidationError("--rate-limit doit être >= 0 et --timeout > 0.")

    language = validate_language_code(args.language)
    query = validate_cli_query(args.query) if args.query is not None else None

    return ExtractionConfig(
        sources=tuple(args.sources),
        output_dir=args.output_dir,
        max_items_per_source=args.max_items,
        language=language,
        query=query,
        download_images=bool(args.download_images),
        verify_images=not bool(args.skip_image_check),
        only_with_accessible_image=bool(args.only_with_accessible_image),
        request_timeout_s=float(args.timeout),
        rate_limit_delay_s=float(args.rate_limit),
        pii_hash_salt=get_pii_hash_salt(),
        user_agent=os.environ.get(
            "EXTRACTOR_USER_AGENT",
            "DataExtractor/0.1 (+https://example.local/contact)",
        ),
    )


def main(argv: Sequence[str] | None = None) -> int:
    """Point d'entrée principal : valide les paramètres, exécute le pipeline et retourne un code."""
    load_dotenv_file()
    args = build_parser().parse_args(argv)
    logger = configure_logging(level=args.log_level, log_file=args.log_file)

    try:
        config = _validate_args_to_config(args)
        http_client = SecureHttpClient(
            user_agent=config.user_agent,
            timeout_s=config.request_timeout_s,
            rate_limit_delay_s=config.rate_limit_delay_s,
            max_image_bytes=config.max_image_bytes,
        )
        extractors = build_extractors(
            sources=config.sources,
            http_client=http_client,
            config=config,
            enrich_missing_images=not args.no_enrich_html,
            fakeddit_dir=args.fakeddit_dir,
            fakeddit_split=args.fakeddit_split,
            seed=int(args.seed),
            newsdata_max_pages=int(args.newsdata_max_pages),
            strict_missing_dataset=True,
        )

        result = MultimodalExtractionPipeline(
            extractors=extractors,
            http_client=http_client,
            config=config,
        ).run()
        logger.info("Sorties disponibles : JSON=%s | CSV=%s", result.json_path, result.csv_path)
        return 0
    except (ValidationError, ConfigurationError) as exc:
        logger.error("Erreur de configuration ou d'argument : %s", exc)
        return 2
    except Exception as exc:
        logger.error("Erreur inattendue lors de l'exécution du pipeline (%s).", type(exc).__name__)
        return 1


if __name__ == "__main__":
    sys.exit(main())
