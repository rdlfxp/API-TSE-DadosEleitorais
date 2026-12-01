"""X-Service-Token: cota propria para o BFF do site, separada da por IP."""
from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app import main as main_module
from app.infra.service_token import match_service_token, parse_service_tokens

TOKEN, OLD_TOKEN = "tok-novo-0123456789", "tok-antigo-0123456789"


@pytest.fixture
def limits():
    s = main_module.settings
    saved = (s.rate_limit_enabled, s.rate_limit_max_requests_per_ip, s.rate_limit_window_seconds, s.service_tokens, s.rate_limit_max_requests_per_service_token)
    s.rate_limit_enabled, s.rate_limit_window_seconds = True, 60
    s.rate_limit_max_requests_per_ip, s.rate_limit_max_requests_per_service_token = 2, 5
    s.service_tokens = f"{TOKEN}, {OLD_TOKEN}"
    main_module.RATE_LIMIT_COUNTERS.clear()
    yield s
    (s.rate_limit_enabled, s.rate_limit_max_requests_per_ip, s.rate_limit_window_seconds, s.service_tokens, s.rate_limit_max_requests_per_service_token) = saved
    main_module.RATE_LIMIT_COUNTERS.clear()


@pytest.fixture
def http():
    with TestClient(main_module.app) as c:
        yield c


def _get(http, token=None, ip="203.0.113.7"):
    headers = {"X-Forwarded-For": ip}
    if token is not None:
        headers["X-Service-Token"] = token
    return http.get("/health", headers=headers)


def test_token_has_its_own_larger_quota(http, limits):
    assert [_get(http, TOKEN).status_code for _ in range(5)] == [200] * 5
    blocked = _get(http, TOKEN)
    assert blocked.status_code == 429 and "token de servico" in blocked.json()["message"]


def test_service_traffic_does_not_consume_the_ip_quota(http, limits):
    for _ in range(5):
        assert _get(http, TOKEN).status_code == 200
    assert _get(http).status_code == 200 and _get(http).status_code == 200  # cota por IP intacta (2)
    assert _get(http).status_code == 429


def test_ip_quota_does_not_consume_the_token_quota(http, limits):
    for _ in range(3):
        _get(http)
    assert _get(http, TOKEN).status_code == 200


def test_quota_is_per_token_not_per_ip(http, limits):
    for ip in ("198.51.100.1", "198.51.100.2", "198.51.100.3", "198.51.100.4", "198.51.100.5"):
        assert _get(http, TOKEN, ip=ip).status_code == 200  # 5 IPs diferentes, 1 pedido cada
    assert _get(http, TOKEN, ip="198.51.100.6").status_code == 429  # 6o pedido do mesmo token (cota 5)
    assert _get(http, OLD_TOKEN, ip="198.51.100.4").status_code == 200  # outro token, outra cota


def test_invalid_token_is_401_and_never_falls_back_to_ip(http, limits):
    response = _get(http, "errado")
    assert response.status_code == 401
    assert response.json()["code"] == "UNAUTHORIZED" and response.headers["cache-control"].startswith("no-store")
    assert _get(http, "").status_code == 401


def test_feature_off_when_no_tokens_configured(http, limits):
    limits.service_tokens = None
    assert _get(http, TOKEN).status_code == 401
    assert _get(http).status_code == 200


def test_raw_token_never_reaches_the_counters(http, limits):
    _get(http, TOKEN)
    assert all(TOKEN not in str(key) for key in main_module.RATE_LIMIT_COUNTERS)
    assert any(str(key[0]).startswith("svc:") for key in main_module.RATE_LIMIT_COUNTERS)


def test_helpers():
    assert parse_service_tokens(" a, b ,,") == ["a", "b"] and parse_service_tokens(None) == []
    label = match_service_token("a", ["b", "a"])
    assert label and label.startswith("svc:") and "a" != label and match_service_token("c", ["a"]) is None
    assert match_service_token("a", []) is None
