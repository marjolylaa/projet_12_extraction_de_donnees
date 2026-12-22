"""Point d'entrée CLI automatisable pour le pipeline de transformation (`data-transformer`)."""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Sequence
from pathlib import Path

from data_extractor.application.transform_pipeline import TransformationPipeline
from data_extractor.domain.transform_models import TransformConfig
from data_extractor.infrastructure.logging_config import configure_logging


def build_transform_parser() -> argparse.ArgumentParser:
    """Construit le parser CLI de transformation avec paramètres configurables."""
    parser = argparse.ArgumentParser(
        prog="data-transformer",
        description="Pipeline reproductible de transformation de données multimodales (texte + image).",
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("data/output/dataset.json"),
        help="Chemin du fichier brut issu de l'étape 2 (.json ou .csv).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data/processed"),
        help="Dossier de destination pour dataset_transformed.json et dataset_transformed.csv.",
    )
    parser.add_argument(
        "--min-text-words",
        type=int,
        default=3,
        help="Seuil minimal de mots pour considérer le texte exploitable (>= 1).",
    )
    parser.add_argument(
        "--only-multimodal",
        action="store_true",
        help="Ne conserve que les publications avec association texte-image valide.",
    )
    parser.add_argument(
        "--keep-inline-urls",
        action="store_true",
        help="Conserve les URLs présentes dans le texte brut au lieu de les nettoyer.",
    )
    parser.add_argument(
        "--log-level",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        default=os.environ.get("LOG_LEVEL", "INFO"),
        help="Niveau de verbosité des logs.",
    )
    parser.add_argument(
        "--log-file",
        type=Path,
        default=Path("logs/transformation.log"),
        help="Chemin du fichier de journalisation de la transformation.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Valide les paramètres, exécute lecture -> traitement -> export et retourne un code."""
    parser = build_transform_parser()
    args = parser.parse_args(argv)
    logger = configure_logging(level=args.log_level, log_file=args.log_file)

    try:
        if args.min_text_words < 1 or args.min_text_words > 1000:
            raise ValueError("--min-text-words doit être compris entre 1 et 1000.")

        config = TransformConfig(
            min_text_words=args.min_text_words,
            only_multimodal=bool(args.only_multimodal),
            strip_inline_urls=not bool(args.keep_inline_urls),
        )
        pipeline = TransformationPipeline(
            input_path=args.input,
            output_dir=args.output_dir,
            config=config,
        )
        result = pipeline.run()
        logger.info(
            "Transformation réussie : %d enregistrement(s) | hash=%s",
            len(result.records),
            result.reproducibility_hash[:12],
        )
        return 0
    except (FileNotFoundError, ValueError) as exc:
        logger.error("Erreur de paramètre ou d'entrée : %s", exc)
        return 2
    except Exception as exc:
        logger.error("Erreur inattendue lors de la transformation (%s).", type(exc).__name__)
        return 1


if __name__ == "__main__":
    sys.exit(main())
