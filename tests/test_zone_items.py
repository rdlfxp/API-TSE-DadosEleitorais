"""Itens de zona sempre trazem zone_id, municipio, uf e codigos, em qualquer cargo (#5)."""
from __future__ import annotations

import duckdb
import pandas as pd
import pytest

from app.services.analytics.duckdb_service import DuckDBAnalyticsService
from app.services.analytics.pandas_service import AnalyticsService


def _row(cargo, uf, ue, cd, zona, sq, votes, ano=2026) -> dict:
    return {
        "ANO_ELEICAO": ano, "NR_TURNO": 1, "SG_UF": uf, "NM_UE": ue, "CD_MUNICIPIO": cd, "NR_ZONA": zona,
        "DS_CARGO": cargo, "SQ_CANDIDATO": sq, "NM_CANDIDATO": f"C{sq}", "SG_PARTIDO": "XX",
        "DS_SIT_TOT_TURNO": "ELEITO", "QT_VOTOS_NOMINAIS_VALIDOS": votes,
    }


@pytest.fixture
def service(tmp_path):
    rows = [
        # Presidente: a zona 372 existe em Sao Paulo e tambem em Campinas (numero repete entre cidades).
        _row("Presidente", "SP", "SÃO PAULO", 71072, 372, 1, 100),
        _row("Presidente", "SP", "SÃO PAULO", 71072, 1, 1, 40),
        _row("Presidente", "SP", "CAMPINAS", 62910, 372, 1, 60),
        _row("Presidente", "SP", "SÃO PAULO", 71072, 372, 2, 10),
        # Vereador (escopo municipal).
        _row("Vereador", "SP", "SÃO PAULO", 71072, 3, 50, 7, ano=2024),
        _row("Vereador", "SP", "SÃO PAULO", 71072, 4, 50, 9, ano=2024),
    ]
    path = tmp_path / "analytics.parquet"
    conn = duckdb.connect()
    try:
        conn.register("f", pd.DataFrame(rows))
        conn.execute(f"COPY f TO '{str(path).replace(chr(39), chr(39) * 2)}' (FORMAT PARQUET)")
    finally:
        conn.close()
    svc = DuckDBAnalyticsService.from_file(str(path), default_top_n=20, max_top_n=100)
    yield svc
    svc.close()


REQUIRED = ("zone_id", "zone_name", "municipio", "uf", "cd_municipio", "cd_municipio_ibge")


def _zones(service, **kw):
    return service.candidate_vote_distribution(level="zona", page=1, page_size=100, **kw)["items"]


def test_state_office_zone_items_carry_all_identifying_fields(service):
    items = _zones(service, candidate_id="1", year=2026, office="Presidente", state="SP")
    assert len(items) == 3
    for item in items:
        assert all(item.get(field) not in (None, "") for field in REQUIRED), item
    assert {(i["cd_municipio_ibge"], i["zone_id"]) for i in items} == {
        ("3550308", "372"), ("3550308", "1"), ("3509502", "372"),
    }


def test_zone_number_comes_from_the_field_not_the_label(service):
    items = _zones(service, candidate_id="1", year=2026, office="Presidente", state="SP", municipality="SAO PAULO")
    top = max(items, key=lambda i: i["votes"])
    assert top["zone_id"] == "372" and top["municipio"] == "SÃO PAULO" and top["uf"] == "SP"
    assert top["label"] == "SÃO PAULO - Zona 372"  # rotulo preservado


def test_same_zone_number_in_two_cities_is_distinguishable(service):
    items = _zones(service, candidate_id="1", year=2026, office="Presidente", state="SP")
    zone_372 = [i for i in items if i["zone_id"] == "372"]
    assert len(zone_372) == 2
    assert {i["municipio"] for i in zone_372} == {"SÃO PAULO", "CAMPINAS"}


def test_municipal_office_zone_items_also_carry_codes(service):
    items = _zones(service, candidate_id="50", year=2024, office="Vereador")
    assert len(items) == 2
    for item in items:
        assert all(item.get(field) not in (None, "") for field in REQUIRED), item
        assert item["cd_municipio_ibge"] == "3550308"


@pytest.fixture
def compact_services(tmp_path):
    analytics_rows = [
        {
            "ANO_ELEICAO": 2022, "NR_TURNO": 1, "SG_UF": "SP", "NM_UE": "SÃO PAULO",
            "CD_MUNICIPIO": None, "NR_ZONA": None, "DS_CARGO": "Deputado Federal",
            "SQ_CANDIDATO": 1001, "NR_CANDIDATO": 1111,
            "NM_CANDIDATO": "MARIA CIVIL DA SILVA", "NM_URNA_CANDIDATO": "MARIA URNA",
            "SG_PARTIDO": "AA", "DS_SIT_TOT_TURNO": "ELEITO", "QT_VOTOS_NOMINAIS_VALIDOS": 600,
        },
        {
            "ANO_ELEICAO": 2022, "NR_TURNO": 1, "SG_UF": "SP", "NM_UE": "SÃO PAULO",
            "CD_MUNICIPIO": None, "NR_ZONA": None, "DS_CARGO": "Deputado Estadual",
            "SQ_CANDIDATO": 1002, "NR_CANDIDATO": 22222,
            "NM_CANDIDATO": "JOAO ESTADUAL", "NM_URNA_CANDIDATO": "JOAO EST",
            "SG_PARTIDO": "BB", "DS_SIT_TOT_TURNO": "ELEITO", "QT_VOTOS_NOMINAIS_VALIDOS": 250,
        },
        {
            "ANO_ELEICAO": 2022, "NR_TURNO": 1, "SG_UF": "DF", "NM_UE": "DISTRITO FEDERAL",
            "CD_MUNICIPIO": None, "NR_ZONA": None, "DS_CARGO": "Deputado Distrital",
            "SQ_CANDIDATO": 1003, "NR_CANDIDATO": 33333,
            "NM_CANDIDATO": "ANA DISTRITAL", "NM_URNA_CANDIDATO": "ANA DIST",
            "SG_PARTIDO": "CC", "DS_SIT_TOT_TURNO": "ELEITO", "QT_VOTOS_NOMINAIS_VALIDOS": 90,
        },
        {
            "ANO_ELEICAO": 2026, "NR_TURNO": 1, "SG_UF": "SP", "NM_UE": "SÃO PAULO",
            "CD_MUNICIPIO": None, "NR_ZONA": None, "DS_CARGO": "Governador",
            "SQ_CANDIDATO": 1004, "NR_CANDIDATO": 44,
            "NM_CANDIDATO": "CARLOS GOV", "NM_URNA_CANDIDATO": "CARLOS GOV",
            "SG_PARTIDO": "DD", "DS_SIT_TOT_TURNO": "2º TURNO", "QT_VOTOS_NOMINAIS_VALIDOS": 400,
        },
        {
            "ANO_ELEICAO": 2026, "NR_TURNO": 2, "SG_UF": "SP", "NM_UE": "SÃO PAULO",
            "CD_MUNICIPIO": None, "NR_ZONA": None, "DS_CARGO": "Governador",
            "SQ_CANDIDATO": 1004, "NR_CANDIDATO": 44,
            "NM_CANDIDATO": "CARLOS GOV", "NM_URNA_CANDIDATO": "CARLOS GOV",
            "SG_PARTIDO": "DD", "DS_SIT_TOT_TURNO": "ELEITO", "QT_VOTOS_NOMINAIS_VALIDOS": 500,
        },
        {
            "ANO_ELEICAO": 2018, "NR_TURNO": 1, "SG_UF": "SP", "NM_UE": "SÃO PAULO",
            "CD_MUNICIPIO": None, "NR_ZONA": None, "DS_CARGO": "Senador",
            "SQ_CANDIDATO": 1005, "NR_CANDIDATO": 555,
            "NM_CANDIDATO": "PEDRO SEN", "NM_URNA_CANDIDATO": "PEDRO SEN",
            "SG_PARTIDO": "EE", "DS_SIT_TOT_TURNO": "ELEITO", "QT_VOTOS_NOMINAIS_VALIDOS": 700,
        },
    ]
    zone_rows = [
        {"ano": 2022, "turno": 1, "uf": "SP", "cd_municipio": "71072", "nm_municipio": "SÃO PAULO", "nr_zona": 258, "cd_cargo": 6, "ds_cargo": "Deputado Federal", "sq_candidato": 1001, "nr_candidato": 1111, "nm_urna_candidato": "MARIA URNA", "sg_partido": "AA", "votos": 350},
        {"ano": 2022, "turno": 1, "uf": "SP", "cd_municipio": "71072", "nm_municipio": "SÃO PAULO", "nr_zona": 1, "cd_cargo": 6, "ds_cargo": "Deputado Federal", "sq_candidato": 1001, "nr_candidato": 1111, "nm_urna_candidato": "MARIA URNA", "sg_partido": "AA", "votos": 100},
        {"ano": 2022, "turno": 1, "uf": "SP", "cd_municipio": "62910", "nm_municipio": "CAMPINAS", "nr_zona": 372, "cd_cargo": 6, "ds_cargo": "Deputado Federal", "sq_candidato": 1001, "nr_candidato": 1111, "nm_urna_candidato": "MARIA URNA", "sg_partido": "AA", "votos": 150},
        {"ano": 2022, "turno": 1, "uf": "SP", "cd_municipio": "71072", "nm_municipio": "SÃO PAULO", "nr_zona": 2, "cd_cargo": 7, "ds_cargo": "Deputado Estadual", "sq_candidato": 1002, "nr_candidato": 22222, "nm_urna_candidato": "JOAO EST", "sg_partido": "BB", "votos": 250},
        {"ano": 2022, "turno": 1, "uf": "DF", "cd_municipio": "97012", "nm_municipio": "BRASÍLIA", "nr_zona": 1, "cd_cargo": 8, "ds_cargo": "Deputado Distrital", "sq_candidato": 1003, "nr_candidato": 33333, "nm_urna_candidato": "ANA DIST", "sg_partido": "CC", "votos": 90},
        {"ano": 2026, "turno": 1, "uf": "SP", "cd_municipio": "71072", "nm_municipio": "SÃO PAULO", "nr_zona": 10, "cd_cargo": 3, "ds_cargo": "Governador", "sq_candidato": 1004, "nr_candidato": 44, "nm_urna_candidato": "CARLOS GOV", "sg_partido": "DD", "votos": 400},
        {"ano": 2026, "turno": 2, "uf": "SP", "cd_municipio": "62910", "nm_municipio": "CAMPINAS", "nr_zona": 372, "cd_cargo": 3, "ds_cargo": "Governador", "sq_candidato": 1004, "nr_candidato": 44, "nm_urna_candidato": "CARLOS GOV", "sg_partido": "DD", "votos": 500},
        {"ano": 2018, "turno": 1, "uf": "SP", "cd_municipio": "71072", "nm_municipio": "SÃO PAULO", "nr_zona": 5, "cd_cargo": 5, "ds_cargo": "Senador", "sq_candidato": 1005, "nr_candidato": 555, "nm_urna_candidato": "PEDRO SEN", "sg_partido": "EE", "votos": 700},
    ]
    analytics_path = tmp_path / "analytics.parquet"
    zone_path = tmp_path / "candidate_zone_votes.parquet"
    pd.DataFrame(analytics_rows).to_parquet(analytics_path, index=False)
    pd.DataFrame(zone_rows).to_parquet(zone_path, index=False)

    duck = DuckDBAnalyticsService.from_file(str(analytics_path), default_top_n=20, max_top_n=100)
    pandas_svc = AnalyticsService.from_file(str(analytics_path), default_top_n=20, max_top_n=100)
    yield duck, pandas_svc
    duck.close()


@pytest.mark.parametrize(
    ("cid", "year", "office", "state", "expected_ibge_zones"),
    [
        ("1001", 2022, "Deputado Federal", "SP", {("3550308", "258"), ("3550308", "1"), ("3509502", "372")}),
        ("1002", 2022, "Deputado Estadual", "SP", {("3550308", "2")}),
        ("1003", 2022, "Deputado Distrital", "DF", {("5300108", "1")}),
        ("1004", 2026, "Governador", "SP", {("3550308", "10"), ("3509502", "372")}),
        ("1005", 2018, "Senador", "SP", {("3550308", "5")}),
    ],
)
def test_compact_offices_resolve_zones_from_side_table_with_parity(
    compact_services, cid, year, office, state, expected_ibge_zones
):
    duck, pandas_svc = compact_services
    duck_res = duck.candidate_vote_distribution(
        candidate_id=cid, level="zona", year=year, state=state, office=office, page=1, page_size=100
    )
    pandas_res = pandas_svc.candidate_vote_distribution(
        candidate_id=cid, level="zona", year=year, state=state, office=office, page=1, page_size=100
    )
    assert duck_res == pandas_res
    items = duck_res["items"]
    assert {(i["cd_municipio_ibge"], i["zone_id"]) for i in items} == expected_ibge_zones
    for item in items:
        assert all(item.get(field) not in (None, "") for field in REQUIRED), item


@pytest.mark.parametrize("identifier", ["1001", "1111", "MARIA CIVIL DA SILVA"])
def test_compact_office_zone_lookup_by_sq_number_and_civil_name(compact_services, identifier):
    duck, pandas_svc = compact_services
    duck_res = duck.candidate_vote_distribution(
        candidate_id=identifier, level="zona", year=2022, state="SP", office="Deputado Federal", page=1, page_size=100
    )
    pandas_res = pandas_svc.candidate_vote_distribution(
        candidate_id=identifier, level="zona", year=2022, state="SP", office="Deputado Federal", page=1, page_size=100
    )
    assert len(duck_res["items"]) == 3
    assert duck_res["total_candidate_votes"] == 600
    assert duck_res["items"] == pandas_res["items"]


def test_compact_office_zone_municipality_filters(compact_services):
    duck, pandas_svc = compact_services
    for mun, expected_zones in [("CAMPINAS", {"372"}), ("SAO PAULO", {"258", "1"})]:
        duck_items = _zones(
            duck, candidate_id="1001", year=2022, office="Deputado Federal", state="SP", municipality=mun
        )
        pandas_items = _zones(
            pandas_svc, candidate_id="1001", year=2022, office="Deputado Federal", state="SP", municipality=mun
        )
        assert {i["zone_id"] for i in duck_items} == expected_zones
        assert duck_items == pandas_items
