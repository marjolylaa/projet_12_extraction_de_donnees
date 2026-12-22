"""Utilitaires d'infrastructure pour le chargement sécurisé des variables d'environnement."""

from __future__ import annotations

import logging
import os
from pathlib import Path

logger = logging.getLogger("data_extractor.env")

_DEFAULT_DEV_SALT = "default-dev-salt"


def load_dotenv_file(env_path: Path = Path(".env")) -> None:
    """Charge proprement un fichier .env local sans écraser les variables déjà définies."""
    if not env_path.is_file():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", maxsplit=1)
        clean_key = key.strip()
        clean_value = value.strip().strip('"').strip("'")
        if clean_key and clean_key not in os.environ:
            os.environ[clean_key] = clean_value


def get_pii_hash_salt() -> str:
    """Récupère PII_HASH_SALT depuis l'environnement en avertissant si la valeur dev est utilisée."""
    salt = os.environ.get("PII_HASH_SALT", _DEFAULT_DEV_SALT).strip() or _DEFAULT_DEV_SALT
    if salt == _DEFAULT_DEV_SALT:
        logger.warning(
            "PII_HASH_SALT utilise la valeur de développement par défaut ; "
            "définissez un sel aléatoire fort dans .env en production."
        )
    return salt
