"""Permet d'exécuter le pipeline via `python -m data_extractor`."""

from __future__ import annotations

import sys

from data_extractor.cli import main

if __name__ == "__main__":
    sys.exit(main())
