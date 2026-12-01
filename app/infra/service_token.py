"""Token de servico (BFF do site): cota de rate limit propria, separada da por IP.

O token nao libera dados novos (a API continua publica para leitura); ele so identifica
um cliente de confianca para que o trafego do site nao concorra com o app iOS pela cota
por IP, ja que a Cloudflare entrega poucos IPs de saida.
"""
from __future__ import annotations

import hashlib
import secrets

SERVICE_TOKEN_HEADER = "X-Service-Token"


def parse_service_tokens(raw: str | None) -> list[str]:
    """Aceita varios tokens separados por virgula (rotacao sem downtime)."""
    return [token.strip() for token in (raw or "").split(",") if token.strip()]


def match_service_token(provided: str, configured: list[str]) -> str | None:
    """Devolve um rotulo estavel e nao reversivel do token valido, ou None.

    Compara contra todos os tokens (sem curto-circuito) em tempo constante.
    """
    matched: str | None = None
    for token in configured:
        if secrets.compare_digest(provided.encode(), token.encode()):
            matched = "svc:" + hashlib.sha256(token.encode()).hexdigest()[:12]
    return matched
