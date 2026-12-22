"""Exceptions métier et de configuration transversales de la couche Domaine."""

from __future__ import annotations


class ValidationError(ValueError):
    """Levée lorsqu'une entrée externe viole une politique de validation."""


class ConfigurationError(RuntimeError):
    """Levée lorsqu'un paramètre ou secret indispensable (ex: clé API, DB, Fernet) est absent."""
