"""Fixtures compartilhadas da suite."""
from __future__ import annotations

import pytest

from app import main as main_module


@pytest.fixture(autouse=True)
def _rate_limit_off_by_default():
    """O limite por IP e global ao processo: sem isso, a suite inteira (todos os testes
    chegam como o mesmo IP) estoura 120 req/min e passa a receber 429 no CI.
    Testes que exercitam o limite ligam `rate_limit_enabled` explicitamente."""
    settings = main_module.settings
    saved = settings.rate_limit_enabled
    settings.rate_limit_enabled = False
    main_module.RATE_LIMIT_COUNTERS.clear()
    yield
    settings.rate_limit_enabled = saved
    main_module.RATE_LIMIT_COUNTERS.clear()
