"""GET /v1/analytics/resultado-municipios: lider e margem por municipio, base do mapa coropletico."""
from __future__ import annotations

import duckdb
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from app import main as main_module
from app.infra import cache as cache_state
from app.services.analytics import AnalyticsService
from app.services.analytics.duckdb_service import DuckDBAnalyticsService
from app.services.analytics.municipal_results import build_municipal_results

SP, CAMPINAS = ("71072", "SÃO PAULO"), ("62910", "CAMPINAS")


def _row(ano, turno, cargo, muni, zona, sq, numero, urna, partido, votos, sit="ELEITO") -> dict:
    cd, nome = muni
    return {
        "ANO_ELEICAO": ano, "NR_TURNO": turno, "SG_UF": "SP", "NM_UE": nome, "CD_MUNICIPIO": int(cd),
        "NR_ZONA": zona, "DS_CARGO": cargo, "SQ_CANDIDATO": sq, "NR_CANDIDATO": numero,
        "NM_CANDIDATO": f"NOME {urna}", "NM_URNA_CANDIDATO": urna, "SG_PARTIDO": partido,
        "DS_SIT_TOT_TURNO": sit, "QT_VOTOS_NOMINAIS_VALIDOS": votos,
    }


def _analytics() -> pd.DataFrame:
    pres = lambda t, m, z, sq, n, u, p, v: _row(2022, t, "Presidente", m, z, sq, n, u, p, v)  # noqa: E731
    pref = lambda t, m, sq, n, u, p, v, s: _row(2024, t, "Prefeito", m, 1, sq, n, u, p, v, s)  # noqa: E731
    rows = [
        # Presidente 2022, 1o turno: Sao Paulo em duas zonas; Campinas empata Lula x Bolsonaro.
        pres(1, SP, 1, 1, 13, "LULA", "PT", 100), pres(1, SP, 1, 2, 22, "BOLSONARO", "PL", 90), pres(1, SP, 1, 3, 12, "CIRO", "PDT", 30),
        pres(1, SP, 2, 1, 13, "LULA", "PT", 50), pres(1, SP, 2, 2, 22, "BOLSONARO", "PL", 70), pres(1, SP, 2, 3, 12, "CIRO", "PDT", 10),
        pres(1, CAMPINAS, 1, 1, 13, "LULA", "PT", 80), pres(1, CAMPINAS, 1, 2, 22, "BOLSONARO", "PL", 80), pres(1, CAMPINAS, 1, 3, 12, "CIRO", "PDT", 5),
        # 2o turno.
        pres(2, SP, 1, 1, 13, "LULA", "PT", 120), pres(2, SP, 1, 2, 22, "BOLSONARO", "PL", 100),
        pres(2, SP, 2, 1, 13, "LULA", "PT", 60), pres(2, SP, 2, 2, 22, "BOLSONARO", "PL", 90),
        pres(2, CAMPINAS, 1, 1, 13, "LULA", "PT", 90), pres(2, CAMPINAS, 1, 2, 22, "BOLSONARO", "PL", 70),
        # Prefeito 2024: Sao Paulo teve 2o turno, Campinas fechou no 1o.
        pref(1, SP, 21, 15, "NUNES", "MDB", 500, "2º TURNO"), pref(1, SP, 22, 50, "BOULOS", "PSOL", 480, "2º TURNO"), pref(1, SP, 23, 30, "MARCAL", "NOVO", 100, "NÃO ELEITO"),
        pref(2, SP, 21, 15, "NUNES", "MDB", 600, "ELEITO"), pref(2, SP, 22, 50, "BOULOS", "PSOL", 450, "NÃO ELEITO"),
        pref(1, CAMPINAS, 31, 12, "DR. HELIO", "PDT", 300, "ELEITO"), pref(1, CAMPINAS, 32, 40, "CARMO", "PSB", 200, "NÃO ELEITO"),
        # Governador 2022: compactado no analytics (sem municipio); o detalhe vem da tabela de zonas.
        {**_row(2022, 1, "Governador", SP, None, 10, 45, "TARCISIO", "REPUBLICANOS", 999999), "CD_MUNICIPIO": None, "NM_UE": "SÃO PAULO"},
    ]
    return pd.DataFrame(rows)


def _zone_votes() -> pd.DataFrame:
    def z(turno, muni, zona, cargo, sq, numero, urna, partido, votos):
        return {"ano": 2022, "turno": turno, "uf": "SP", "cd_municipio": muni[0], "nm_municipio": muni[1], "nr_zona": zona,
                "cd_cargo": 3, "ds_cargo": cargo, "sq_candidato": sq, "nr_candidato": numero, "nm_urna_candidato": urna,
                "sg_partido": partido, "votos": votos}
    rows = [
        z(1, SP, 1, "Governador", 10, 45, "TARCISIO", "REPUBLICANOS", 200), z(1, SP, 1, "Governador", 11, 13, "HADDAD", "PT", 150),
        z(1, SP, 2, "Governador", 10, 45, "TARCISIO", "REPUBLICANOS", 100), z(1, SP, 2, "Governador", 11, 13, "HADDAD", "PT", 120),
        z(1, CAMPINAS, 1, "Governador", 10, 45, "TARCISIO", "REPUBLICANOS", 60), z(1, CAMPINAS, 1, "Governador", 11, 13, "HADDAD", "PT", 90),
        z(2, SP, 1, "Governador", 10, 45, "TARCISIO", "REPUBLICANOS", 210), z(2, SP, 1, "Governador", 11, 13, "HADDAD", "PT", 160),
        z(2, SP, 2, "Governador", 10, 45, "TARCISIO", "REPUBLICANOS", 110), z(2, SP, 2, "Governador", 11, 13, "HADDAD", "PT", 130),
        z(2, CAMPINAS, 1, "Governador", 10, 45, "TARCISIO", "REPUBLICANOS", 70), z(2, CAMPINAS, 1, "Governador", 11, 13, "HADDAD", "PT", 95),
        z(1, CAMPINAS, 1, "Deputado Federal", 40, 4000, "FULANO", "PL", 500), z(1, CAMPINAS, 1, "Deputado Federal", 41, 1313, "BELTRANO", "PT", 300),
    ]
    return pd.DataFrame(rows)


def _pandas_service() -> AnalyticsService:
    service = AnalyticsService(dataframe=_analytics(), default_top_n=20, max_top_n=100)
    service.candidate_zone_votes_df = _zone_votes()
    return service


def _copy_to_parquet(frame: pd.DataFrame, path) -> None:
    conn = duckdb.connect()
    try:
        conn.register("f", frame)
        conn.execute(f"COPY f TO '{str(path).replace(chr(39), chr(39) * 2)}' (FORMAT PARQUET)")
    finally:
        conn.close()


@pytest.fixture
def client():
    cache_state.ANALYTICS_CACHE.clear()
    with TestClient(main_module.app) as test_client:
        main_module.service = _pandas_service()
        yield test_client
    main_module.service = None
    cache_state.ANALYTICS_CACHE.clear()


def _get(client: TestClient, **params):
    return client.get("/v1/analytics/resultado-municipios", params=params)


def _by_name(payload: dict) -> dict:
    return {item["nome"]: item for item in payload["items"]}


def test_presidente_sums_zones_and_ranks_each_municipality(client: TestClient):
    payload = _get(client, ano=2022, cargo="Presidente", uf="sp", turno=2).json()
    assert (payload["ano"], payload["cargo"], payload["uf"], payload["turno"], payload["total"]) == (2022, "Presidente", "SP", 2, 2)
    sao_paulo = _by_name(payload)["SÃO PAULO"]
    assert (sao_paulo["cd_municipio"], sao_paulo["cd_municipio_ibge"]) == ("71072", "3550308")
    assert sao_paulo["turno_referencia"] == 2 and sao_paulo["total_votos_nominais"] == 370
    lead, second = sao_paulo["candidatos"][:2]
    assert (lead["nome_urna"], lead["partido"], lead["votos"]) == ("BOLSONARO", "PL", 190)  # 100 + 90 nas duas zonas
    assert (second["nome_urna"], second["votos"]) == ("LULA", 180)  # 120 + 60


def test_leader_is_the_most_voted_even_when_zones_disagree(client: TestClient):
    sao_paulo = _by_name(_get(client, ano=2022, cargo="Presidente", uf="SP", turno=2).json())["SÃO PAULO"]
    # Lula 180 x Bolsonaro 190: Bolsonaro lidera o municipio mesmo vencendo so na zona 2.
    assert sao_paulo["candidatos"][0]["nome_urna"] == "BOLSONARO"
    assert sao_paulo["margem_pp"] == pytest.approx((190 - 180) / 370 * 100, abs=1e-3)
    assert sao_paulo["candidatos"][0]["percentual"] == pytest.approx(190 / 370 * 100, abs=1e-3)


def test_without_turno_each_municipality_uses_its_last_round(client: TestClient):
    items = _by_name(_get(client, ano=2022, cargo="Presidente", uf="SP").json())
    assert {item["turno_referencia"] for item in items.values()} == {2}
    prefeitos = _by_name(_get(client, ano=2024, cargo="Prefeito", uf="SP").json())
    assert prefeitos["SÃO PAULO"]["turno_referencia"] == 2  # teve 2o turno
    assert prefeitos["CAMPINAS"]["turno_referencia"] == 1  # fechou no 1o


def test_explicit_turno_filters_the_round(client: TestClient):
    items = _by_name(_get(client, ano=2024, cargo="Prefeito", uf="SP", turno=1).json())
    assert items["SÃO PAULO"]["turno_referencia"] == 1 and len(items["SÃO PAULO"]["candidatos"]) == 3


def test_ties_break_by_candidate_number_and_margin_is_zero(client: TestClient):
    campinas = _by_name(_get(client, ano=2022, cargo="Presidente", uf="SP", turno=1).json())["CAMPINAS"]
    assert [c["numero"] for c in campinas["candidatos"][:2]] == [13, 22]
    assert campinas["margem_pp"] == 0


def test_top_n_limits_candidates_but_margin_still_uses_the_runner_up(client: TestClient):
    full = _by_name(_get(client, ano=2024, cargo="Prefeito", uf="SP", turno=1).json())["SÃO PAULO"]
    short = _by_name(_get(client, ano=2024, cargo="Prefeito", uf="SP", turno=1, top_n=1).json())["SÃO PAULO"]
    assert len(full["candidatos"]) == 3 and len(short["candidatos"]) == 1
    assert short["margem_pp"] == full["margem_pp"] and short["total_votos_nominais"] == full["total_votos_nominais"]


def test_status_only_for_municipal_offices(client: TestClient):
    sao_paulo = _by_name(_get(client, ano=2024, cargo="Prefeito", uf="SP").json())["SÃO PAULO"]
    assert [(c["nome_urna"], c["situacao"]) for c in sao_paulo["candidatos"]] == [("NUNES", "ELEITO"), ("BOULOS", "NÃO ELEITO")]
    presidente = _by_name(_get(client, ano=2022, cargo="Presidente", uf="SP").json())["SÃO PAULO"]
    assert all(c["situacao"] is None for c in presidente["candidatos"])  # a situacao do Presidente e nacional


def test_compact_offices_read_the_zone_votes_table(client: TestClient):
    items = _by_name(_get(client, ano=2022, cargo="governador", uf="SP", turno=1).json())
    assert items["SÃO PAULO"]["candidatos"][0]["votos"] == 300 and items["SÃO PAULO"]["candidatos"][0]["nome_urna"] == "TARCISIO"
    assert items["CAMPINAS"]["candidatos"][0]["nome_urna"] == "HADDAD"  # 90 x 60
    assert _get(client, ano=2022, cargo="Governador", uf="SP").json()["items"][0]["turno_referencia"] == 2
    deputado = _by_name(_get(client, ano=2022, cargo="DEPUTADO FEDERAL", uf="SP").json())
    assert deputado["CAMPINAS"]["candidatos"][0]["nome_urna"] == "FULANO"
    assert list(deputado) == ["CAMPINAS"]  # so ha votos em Campinas nessa amostra


def test_year_alias_and_items_are_alphabetical(client: TestClient):
    payload = _get(client, year=2022, cargo="Presidente", uf="SP").json()
    assert payload["ano"] == 2022 and [i["nome"] for i in payload["items"]] == ["CAMPINAS", "SÃO PAULO"]


def test_missing_data_is_404_and_is_not_cached(client: TestClient):
    for params in ({"ano": 2014, "cargo": "Governador", "uf": "SP"}, {"ano": 2022, "cargo": "Prefeito", "uf": "SP"}, {"ano": 2022, "cargo": "Presidente", "uf": "RJ"}):
        for _ in range(2):
            response = _get(client, **params)
            assert response.status_code == 404 and "Sem resultado" in response.json()["message"]
    assert not any("resultado-municipios" in key for key in cache_state.ANALYTICS_CACHE)


def test_validation_errors(client: TestClient):
    assert _get(client, ano=2022, cargo="Vice-Presidente", uf="SP").status_code == 400
    assert _get(client, cargo="Presidente", uf="SP").status_code == 400  # sem ano
    assert _get(client, ano=2022, cargo="Presidente").status_code == 422  # sem uf
    assert _get(client, ano=2022, cargo="Presidente", uf="SP", top_n=11).status_code == 422
    assert _get(client, ano=2022, cargo="Presidente", uf="SP", turno=3).status_code == 422


def test_repeated_request_is_served_from_the_memory_cache(client: TestClient):
    params = {"ano": 2022, "cargo": "Presidente", "uf": "SP"}
    first = _get(client, **params).json()
    main_module.service = None  # sem servico, so o cache responde
    assert _get(client, **params).json() == first


def test_pure_builder_skips_empty_municipalities_and_unknown_codes():
    rows = [
        ("71072", "SÃO PAULO", 1, "1", 13, "A", "PT", None, 0),
        ("71072", "SÃO PAULO", 1, "2", 22, "B", "PL", None, 0),
        (None, None, 1, "3", 1, "C", "XX", None, 50),
        ("62910", "CAMPINAS", 1, "4", 5, "D", "YY", None, 7),
    ]
    items = build_municipal_results(rows, uf="SP", top_n=3, with_status=False)
    assert [i["nome"] for i in items] == ["CAMPINAS"]
    assert items[0]["margem_pp"] is None and items[0]["candidatos"][0]["percentual"] == 100.0


@pytest.mark.parametrize(
    "kwargs",
    [
        {"ano": 2022, "cargo": "Presidente", "uf": "SP", "turno": 1},
        {"ano": 2022, "cargo": "Presidente", "uf": "SP", "turno": 2, "top_n": 1},
        {"ano": 2022, "cargo": "Presidente", "uf": "SP"},
        {"ano": 2024, "cargo": "Prefeito", "uf": "SP"},
        {"ano": 2024, "cargo": "Prefeito", "uf": "SP", "turno": 1, "top_n": 5},
        {"ano": 2022, "cargo": "Governador", "uf": "SP"},
        {"ano": 2022, "cargo": "Governador", "uf": "SP", "turno": 1},
        {"ano": 2022, "cargo": "Deputado Federal", "uf": "SP"},
        {"ano": 2022, "cargo": "Presidente", "uf": "RJ"},
        {"ano": 2014, "cargo": "Governador", "uf": "SP"},
    ],
)
def test_duckdb_engine_matches_pandas(tmp_path, kwargs):
    analytics_path = tmp_path / "analytics.parquet"
    _copy_to_parquet(_analytics(), analytics_path)
    _copy_to_parquet(_zone_votes(), tmp_path / "candidate_zone_votes.parquet")
    duck = DuckDBAnalyticsService.from_file(str(analytics_path), default_top_n=20, max_top_n=100)
    try:
        assert duck.municipal_results(**kwargs) == _pandas_service().municipal_results(**kwargs)
    finally:
        duck.close()


# ----------------------------- /v1/analytics/resultado-ufs (nivel Brasil do mapa) -----------------------------
def _uf(client: TestClient, **params):
    return client.get("/v1/analytics/resultado-ufs", params=params)


def test_uf_results_sum_all_municipalities_and_rank(client: TestClient):
    payload = _uf(client, ano=2022, cargo="presidente", turno=2).json()
    assert (payload["ano"], payload["cargo"], payload["turno"], payload["total"]) == (2022, "Presidente", 2, 1)
    sp = payload["items"][0]
    assert sp["uf"] == "SP" and sp["turno_referencia"] == 2 and sp["total_votos_nominais"] == 530
    lead, second = sp["candidatos"][:2]
    assert (lead["nome_urna"], lead["votos"]) == ("LULA", 270)  # 120+60+90 em Sao Paulo (2 zonas) e Campinas
    assert (second["nome_urna"], second["votos"]) == ("BOLSONARO", 260)
    assert sp["margem_pp"] == pytest.approx(10 / 530 * 100, abs=1e-3)


def test_uf_results_default_turno_is_the_last_and_turno_filters(client: TestClient):
    assert _uf(client, ano=2022, cargo="Presidente").json()["items"][0]["turno_referencia"] == 2
    first = _uf(client, ano=2022, cargo="Presidente", turno=1, top_n=1).json()["items"][0]
    assert first["turno_referencia"] == 1 and len(first["candidatos"]) == 1 and first["total_votos_nominais"] == 100 + 90 + 30 + 50 + 70 + 10 + 80 + 80 + 5


def test_uf_results_governor_uses_state_level_rows(client: TestClient):
    sp = _uf(client, ano=2022, cargo="Governador").json()["items"][0]
    assert sp["candidatos"][0]["nome_urna"] == "TARCISIO" and sp["candidatos"][0]["votos"] == 999999


def test_uf_results_errors(client: TestClient):
    assert _uf(client, ano=2022, cargo="Prefeito").status_code == 400  # nao e disputa estadual/nacional
    assert _uf(client, ano=2022, cargo="Deputado Federal").status_code == 400
    assert _uf(client, cargo="Presidente").status_code == 400  # sem ano
    assert _uf(client, ano=2022, cargo="Presidente", turno=3).status_code == 422
    for _ in range(2):
        missing = _uf(client, ano=2010, cargo="Senador")
        assert missing.status_code == 404 and "Sem resultado" in missing.json()["message"]
    assert not any("resultado-ufs" in key for key in cache_state.ANALYTICS_CACHE)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"ano": 2022, "cargo": "Presidente"},
        {"ano": 2022, "cargo": "Presidente", "turno": 1, "top_n": 2},
        {"ano": 2022, "cargo": "Governador"},
        {"ano": 2022, "cargo": "Senador"},
    ],
)
def test_uf_results_duckdb_engine_matches_pandas(tmp_path, kwargs):
    analytics_path = tmp_path / "analytics.parquet"
    _copy_to_parquet(_analytics(), analytics_path)
    duck = DuckDBAnalyticsService.from_file(str(analytics_path), default_top_n=20, max_top_n=100)
    try:
        assert duck.uf_results(**kwargs) == _pandas_service().uf_results(**kwargs)
    finally:
        duck.close()
