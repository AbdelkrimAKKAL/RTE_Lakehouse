"""
Client HTTP pour l'API RTE Open Data.

Gère l'authentification OAuth2 client_credentials, le renouvellement automatique
du token et le retry sur les erreurs 429/5xx.
"""
import base64
import logging
import time
from typing import Optional

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from config import TOKEN_URL, CLIENT_ID, CLIENT_SECRET

logger = logging.getLogger(__name__)


class RTEClient:
    """Client OAuth2 + HTTP pour l'API RTE Open Data."""

    def __init__(self, client_id: str = CLIENT_ID, client_secret: str = CLIENT_SECRET):
        if not client_id or not client_secret:
            raise ValueError(
                "RTE_CLIENT_ID et RTE_CLIENT_SECRET sont requis. "
                "Inscris-toi sur https://data.rte-france.com/"
            )
        self._client_id     = client_id
        self._client_secret = client_secret
        self._token: Optional[str] = None
        self._token_expires_at: float = 0
        self._session = self._build_session()

    def _build_session(self) -> requests.Session:
        """Session avec retry automatique sur les erreurs transitoires."""
        session = requests.Session()
        retry_strategy = Retry(
            total=3,
            backoff_factor=2,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET", "POST"],
        )
        adapter = HTTPAdapter(max_retries=retry_strategy)
        session.mount("https://", adapter)
        return session

    def _fetch_token(self) -> str:
        """Obtient un nouveau token via client_credentials."""
        credentials_b64 = base64.b64encode(
            f"{self._client_id}:{self._client_secret}".encode()
        ).decode()

        response = self._session.post(
            TOKEN_URL,
            headers={
                "Authorization": f"Basic {credentials_b64}",
                "Content-Type":  "application/x-www-form-urlencoded",
            },
            data={"grant_type": "client_credentials"},
            timeout=10,
        )
        response.raise_for_status()
        token_data = response.json()

        expires_in             = token_data.get("expires_in", 7200)
        self._token            = token_data["access_token"]
        self._token_expires_at = time.time() + expires_in

        logger.info("Token OAuth2 obtenu (expire dans %ds)", expires_in)
        return self._token

    def _get_valid_token(self) -> str:
        """Retourne le token en cache, ou en récupère un nouveau s'il expire bientôt."""
        if self._token and time.time() < self._token_expires_at - 60:
            return self._token
        return self._fetch_token()

    def get(self, url: str, params: dict) -> dict:
        """GET authentifié vers l'API RTE. Retourne la réponse JSON."""
        token = self._get_valid_token()
        response = self._session.get(
            url,
            headers={
                "Authorization": f"Bearer {token}",
                "Accept":        "application/json",
            },
            params=params,
            timeout=30,
        )
        response.raise_for_status()
        logger.debug("GET %s %s → %d", url, params, response.status_code)
        return response.json()
