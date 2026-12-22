"""Chiffrement applicatif authentifié (Fernet : AES + HMAC-SHA256) des champs sensibles."""

from __future__ import annotations

import os

from cryptography.fernet import Fernet, InvalidToken

from data_extractor.domain.exceptions import ConfigurationError


class CryptoError(RuntimeError):
    """Erreur levée lorsqu'un déchiffrement échoue (jeton corrompu ou clé incorrecte)."""


class FieldEncryptor:
    """Chiffre et déchiffre les colonnes sensibles avant écriture en base de données."""

    def __init__(self, *, key: str | None = None) -> None:
        raw_key = (
            key if key is not None else os.environ.get("DATA_ENCRYPTION_KEY", "")
        ).strip()
        if not raw_key:
            raise ConfigurationError(
                "Clé DATA_ENCRYPTION_KEY manquante : générez une clé Fernet et placez-la dans .env."
            )
        try:
            self._fernet = Fernet(raw_key.encode("ascii"))
        except (ValueError, UnicodeEncodeError) as exc:
            raise ConfigurationError(
                "Format de DATA_ENCRYPTION_KEY invalide (clé Fernet base64 URL-safe requise)."
            ) from exc

    def encrypt(self, value: str | None) -> str | None:
        """Chiffre une chaîne UTF-8 non vide en jeton Fernet authentifié."""
        if value is None or not value:
            return None
        return self._fernet.encrypt(value.encode("utf-8")).decode("ascii")

    def decrypt(self, token: str | None) -> str | None:
        """Déchiffre un jeton Fernet ; échoue de manière sécurisée sans exposer la clé."""
        if token is None or not token:
            return None
        try:
            return self._fernet.decrypt(token.encode("ascii")).decode("utf-8")
        except (InvalidToken, UnicodeEncodeError, ValueError) as exc:
            raise CryptoError("Impossible de déchiffrer la valeur sensible.") from exc
