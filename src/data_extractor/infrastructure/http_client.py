"""Client HTTP sécurisé : TLS strict, anti-SSRF, rate limiting, robots.txt et validation d'images."""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse
from urllib.robotparser import RobotFileParser

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from data_extractor.domain.models import ImageAsset
from data_extractor.domain.validators import (
    MIME_TO_EXTENSION,
    ValidationError,
    validate_image_content_type,
    validate_public_https_url,
)

logger = logging.getLogger("data_extractor.http")

_SAFE_STEM_RE = re.compile(r"[^a-zA-Z0-9_-]+")


class HttpClientError(RuntimeError):
    """Erreur contrôlée lors d'un appel réseau externe."""


_REDIRECT_STATUSES: frozenset[int] = frozenset({301, 302, 303, 307, 308})
_MAX_SAFE_REDIRECTS = 3


def _build_default_session(user_agent: str) -> requests.Session:
    """Crée une session requests avec retries exponentiels sur 429/5xx et HTTPS uniquement."""
    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": user_agent,
            "Accept-Encoding": "gzip, deflate",
        }
    )
    retry = Retry(
        total=3,
        backoff_factor=0.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("HEAD", "GET"),
        respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    return session


def _parse_content_length(raw_value: str | None) -> int | None:
    if raw_value is None:
        return None
    try:
        parsed = int(raw_value.strip())
        return parsed if parsed >= 0 else None
    except ValueError:
        return None


class SecureHttpClient:
    """Encapsule toutes les requêtes HTTP sortantes avec garde-fous de sécurité et de politesse."""

    def __init__(
        self,
        *,
        user_agent: str = "DataExtractor/0.1 (+https://example.local/contact)",
        timeout_s: float = 10.0,
        rate_limit_delay_s: float = 1.0,
        max_image_bytes: int = 10 * 1024 * 1024,
        session: requests.Session | None = None,
        clock_fn: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self._user_agent = user_agent
        self._timeout_s = timeout_s
        self._rate_limit_delay_s = max(0.0, rate_limit_delay_s)
        self._max_image_bytes = max_image_bytes
        self._session = session or _build_default_session(user_agent)
        self._clock_fn = clock_fn
        self._sleep_fn = sleep_fn
        self._last_call_by_host: dict[str, float] = {}
        self._robots_cache: dict[str, RobotFileParser | None] = {}

    def _throttle(self, url: str) -> None:
        """Applique un délai minimal entre deux requêtes vers un même domaine."""
        if self._rate_limit_delay_s <= 0:
            return
        host = (urlparse(url).hostname or "").lower()
        now = self._clock_fn()
        last = self._last_call_by_host.get(host)
        if last is not None:
            elapsed = now - last
            if elapsed < self._rate_limit_delay_s:
                wait_time = self._rate_limit_delay_s - elapsed
                logger.debug("Rate limit sur %s : pause %.2fs", host, wait_time)
                self._sleep_fn(wait_time)
                now = self._clock_fn()
        self._last_call_by_host[host] = now

    def is_allowed_by_robots(self, url: str) -> bool:
        """Vérifie la conformité avec le fichier robots.txt du domaine cible (avec cache)."""
        safe_url = validate_public_https_url(url)
        parsed = urlparse(safe_url)
        host = (parsed.hostname or "").lower()

        if host not in self._robots_cache:
            robots_url = f"https://{host}/robots.txt"
            parser = RobotFileParser()
            try:
                resp = self._session.get(robots_url, timeout=self._timeout_s)
                if resp.status_code == 200:
                    parser.parse(resp.text.splitlines())
                    self._robots_cache[host] = parser
                else:
                    # Pas de robots.txt exploitable -> autorisation par défaut standard RFC 9309
                    self._robots_cache[host] = None
            except requests.RequestException as exc:
                logger.warning("Impossible de lire robots.txt pour %s (%s)", host, type(exc).__name__)
                self._robots_cache[host] = None

        cached = self._robots_cache[host]
        if cached is None:
            return True
        return cached.can_fetch(self._user_agent, safe_url)

    def _request_with_safe_redirects(
        self,
        method: str,
        url: str,
        *,
        params: dict[str, str] | None = None,
        allowed_domains: tuple[str, ...] | None = None,
        stream: bool = False,
    ) -> tuple[str, requests.Response]:
        """Exécute HEAD/GET avec allow_redirects=False et revalide chaque redirection (anti-SSRF)."""
        current_url = validate_public_https_url(url, allowed_domains=allowed_domains)
        current_params = params

        for _ in range(_MAX_SAFE_REDIRECTS + 1):
            self._throttle(current_url)
            if method == "HEAD":
                resp = self._session.head(
                    current_url,
                    timeout=self._timeout_s,
                    allow_redirects=False,
                )
            else:
                kwargs: dict[str, Any] = {
                    "timeout": self._timeout_s,
                    "allow_redirects": False,
                }
                if current_params is not None:
                    kwargs["params"] = current_params
                if stream:
                    kwargs["stream"] = True
                resp = self._session.get(current_url, **kwargs)

            if resp.status_code in _REDIRECT_STATUSES and resp.headers.get("Location"):
                next_raw = urljoin(current_url, str(resp.headers["Location"]))
                resp.close()
                # Revalidation anti-SSRF stricte sur chaque cible de redirection
                current_url = validate_public_https_url(next_raw, allowed_domains=allowed_domains)
                current_params = None
                continue

            return current_url, resp

        raise ValidationError(f"Trop de redirections HTTP (> {_MAX_SAFE_REDIRECTS}).")

    def get_text(
        self,
        url: str,
        *,
        params: dict[str, str] | None = None,
        allowed_domains: tuple[str, ...] | None = None,
    ) -> str:
        """Effectue un GET HTTPS sécurisé (redirections revalidées) et retourne le corps texte."""
        safe_url = validate_public_https_url(url, allowed_domains=allowed_domains)
        try:
            _, response = self._request_with_safe_redirects(
                "GET",
                safe_url,
                params=params,
                allowed_domains=allowed_domains,
            )
            response.raise_for_status()
            return response.text
        except requests.RequestException as exc:
            logger.error("Échec GET texte sur %s (%s)", safe_url, type(exc).__name__)
            raise HttpClientError(f"Erreur réseau lors de la lecture de {safe_url}") from exc

    def get_json(
        self,
        url: str,
        *,
        params: dict[str, str] | None = None,
        allowed_domains: tuple[str, ...] | None = None,
    ) -> dict[str, Any]:
        """Effectue un GET HTTPS sécurisé (redirections revalidées) et retourne un objet JSON."""
        safe_url = validate_public_https_url(url, allowed_domains=allowed_domains)
        try:
            _, response = self._request_with_safe_redirects(
                "GET",
                safe_url,
                params=params,
                allowed_domains=allowed_domains,
            )
            response.raise_for_status()
            payload = response.json()
        except (requests.RequestException, ValueError) as exc:
            logger.error("Échec GET JSON sur %s (%s)", safe_url, type(exc).__name__)
            raise HttpClientError(f"Erreur réseau ou JSON invalide sur {safe_url}") from exc

        if not isinstance(payload, dict):
            raise HttpClientError("Réponse JSON inattendue : un objet dictionnaire est requis.")
        return payload

    def check_image_url(self, url: str) -> ImageAsset:
        """Vérifie qu'un lien d'image est HTTPS, accessible, de type MIME valide et de taille sûre."""
        try:
            final_url, resp = self._request_with_safe_redirects("HEAD", url)
            if resp.status_code in (403, 405):
                # Certains CDN refusent HEAD : repli sur un GET stream fermé immédiatement
                final_url, get_resp = self._request_with_safe_redirects(
                    "GET",
                    final_url,
                    stream=True,
                )
                with get_resp:
                    return self._evaluate_image_headers(final_url, get_resp)
            return self._evaluate_image_headers(final_url, resp)
        except ValidationError as exc:
            return ImageAsset(url=url, accessible=False, error=str(exc))
        except requests.RequestException as exc:
            logger.warning("Image inaccessible %s (%s)", url, type(exc).__name__)
            return ImageAsset(
                url=url,
                accessible=False,
                error=f"Erreur réseau ({type(exc).__name__})",
            )

    def _evaluate_image_headers(self, url: str, resp: requests.Response) -> ImageAsset:
        status = resp.status_code
        content_type = validate_image_content_type(resp.headers.get("Content-Type"))
        content_length = _parse_content_length(resp.headers.get("Content-Length"))

        if status != 200:
            return ImageAsset(
                url=url,
                accessible=False,
                status_code=status,
                content_type=content_type,
                content_length=content_length,
                error=f"Statut HTTP non exploitable : {status}",
            )

        if content_type is None:
            return ImageAsset(
                url=url,
                accessible=False,
                status_code=status,
                content_type=None,
                content_length=content_length,
                error="Type MIME image non autorisé ou absent.",
            )

        if content_length is not None and content_length > self._max_image_bytes:
            return ImageAsset(
                url=url,
                accessible=False,
                status_code=status,
                content_type=content_type,
                content_length=content_length,
                error=f"Taille d'image supérieure à la limite ({self._max_image_bytes} octets).",
            )

        return ImageAsset(
            url=url,
            accessible=True,
            status_code=status,
            content_type=content_type,
            content_length=content_length,
        )

    def download_image(
        self,
        asset: ImageAsset,
        *,
        dest_dir: Path,
        filename_stem: str,
    ) -> ImageAsset:
        """Télécharge une image vérifiée en streaming tout en plafonnant strictement sa taille."""
        if not asset.accessible:
            return asset

        try:
            safe_url = validate_public_https_url(asset.url)
        except ValidationError as exc:
            return ImageAsset(
                url=asset.url,
                accessible=False,
                status_code=asset.status_code,
                content_type=asset.content_type,
                content_length=asset.content_length,
                error=str(exc),
            )

        safe_stem = _SAFE_STEM_RE.sub("_", filename_stem).strip("_") or "image"
        dest_dir.mkdir(parents=True, exist_ok=True)

        target_path: Path | None = None
        try:
            final_url, raw_resp = self._request_with_safe_redirects(
                "GET",
                safe_url,
                stream=True,
            )
            with raw_resp as resp:
                resp.raise_for_status()
                mime = validate_image_content_type(
                    resp.headers.get("Content-Type") or asset.content_type
                )
                if mime is None:
                    return ImageAsset(
                        url=final_url,
                        accessible=False,
                        status_code=resp.status_code,
                        error="Type MIME invalide lors du téléchargement.",
                    )

                ext = MIME_TO_EXTENSION[mime]
                target_path = dest_dir / f"{safe_stem}{ext}"
                written = 0
                with target_path.open("wb") as fh:
                    for chunk in resp.iter_content(chunk_size=16384):
                        if not chunk:
                            continue
                        written += len(chunk)
                        if written > self._max_image_bytes:
                            raise ValueError("Taille maximale dépassée durant le téléchargement.")
                        fh.write(chunk)

                return ImageAsset(
                    url=final_url,
                    accessible=True,
                    status_code=resp.status_code,
                    content_type=mime,
                    content_length=written,
                    local_path=str(target_path),
                )
        except (requests.RequestException, ValidationError, ValueError, OSError) as exc:
            if target_path is not None and target_path.exists():
                target_path.unlink(missing_ok=True)
            logger.warning("Échec téléchargement image %s (%s)", safe_url, type(exc).__name__)
            return ImageAsset(
                url=safe_url,
                accessible=asset.accessible,
                status_code=asset.status_code,
                content_type=asset.content_type,
                content_length=asset.content_length,
                local_path=None,
                error=f"Téléchargement échoué : {exc}",
            )
