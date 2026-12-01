"""Votos por candidato e zona (candidate_zone_votes): agregacao, chaves e leitura do CSV do TSE."""
from __future__ import annotations

import pandas as pd

from scripts import build_candidate_zone_votes as builder

HEADER = list(builder.SOURCE_COLUMNS) + ["QT_VOTOS_NOMINAIS"]


def _row(**kw) -> dict:
    base = {
        "NR_TURNO": "1", "SG_UF": "sp", "CD_MUNICIPIO": "71072", "NM_MUNICIPIO": "SÃO PAULO", "NR_ZONA": "1",
        "CD_CARGO": "6", "DS_CARGO": "Deputado Federal", "SQ_CANDIDATO": "250001", "NR_CANDIDATO": "1234",
        "NM_URNA_CANDIDATO": "FULANO", "SG_PARTIDO": "XYZ", "QT_VOTOS_NOMINAIS_VALIDOS": "10", "QT_VOTOS_NOMINAIS": "99",
    }
    base.update(kw)
    return base


def test_aggregate_sums_valid_votes_per_zone_and_keeps_zone_detail():
    raw = pd.DataFrame(
        [
            _row(NR_ZONA="1", QT_VOTOS_NOMINAIS_VALIDOS="10"),
            _row(NR_ZONA="1", QT_VOTOS_NOMINAIS_VALIDOS="5"),  # mesma chave (ex.: bloco repetido) soma
            _row(NR_ZONA="2", QT_VOTOS_NOMINAIS_VALIDOS="7"),
            _row(CD_MUNICIPIO="1392", NR_ZONA="1", QT_VOTOS_NOMINAIS_VALIDOS="3"),  # outra cidade, mesma zona
        ]
    )
    out = builder.aggregate_frame(raw, 2022).set_index(["cd_municipio", "nr_zona"])
    assert out.loc[("71072", 1), "votos"] == 15  # usa QT_VOTOS_NOMINAIS_VALIDOS, nao QT_VOTOS_NOMINAIS
    assert out.loc[("71072", 2), "votos"] == 7
    assert out.loc[("01392", 1), "votos"] == 3  # codigo do municipio com 5 digitos
    assert (builder.aggregate_frame(raw, 2022)["uf"] == "SP").all()
    assert list(builder.aggregate_frame(raw, 2022).columns) == builder.OUTPUT_COLUMNS


def test_same_sq_in_different_ufs_stays_separate():
    raw = pd.DataFrame([_row(SG_UF="SP", SQ_CANDIDATO="9"), _row(SG_UF="RJ", SQ_CANDIDATO="9", CD_MUNICIPIO="60011")])
    assert len(builder.aggregate_frame(raw, 2018)) == 2


def test_validate_flags_duplicates_and_missing_zone():
    good = builder.aggregate_frame(pd.DataFrame([_row()]), 2022)
    assert builder.validate(good) == []
    assert builder.validate(pd.concat([good, good], ignore_index=True))
    broken = builder.aggregate_frame(pd.DataFrame([_row(NR_ZONA="")]), 2022)
    assert builder.validate(broken)


def test_build_year_reads_latin1_csv_across_chunks_and_merges_split_keys(tmp_path, monkeypatch):
    monkeypatch.setattr(builder, "CHUNK_ROWS", 2)
    rows = [_row(NR_ZONA="1", QT_VOTOS_NOMINAIS_VALIDOS=str(v)) for v in (1, 2, 3)] + [
        _row(NR_ZONA="2", NM_MUNICIPIO="BRASÍLIA", QT_VOTOS_NOMINAIS_VALIDOS="4")
    ]
    path = tmp_path / "votacao_candidato_munzona_2022_BRASIL.csv"
    pd.DataFrame(rows)[HEADER].to_csv(path, sep=";", index=False, encoding="latin1")
    out = builder.build_year(path, 2022).set_index("nr_zona")
    assert out.loc[1, "votos"] == 6  # a chave atravessa os blocos e e somada de novo
    assert out.loc[2, "nm_municipio"] == "BRASÍLIA"


def test_find_source_prefers_year_folder(tmp_path):
    (tmp_path / "2022").mkdir()
    target = tmp_path / "2022" / "votacao_candidato_munzona_2022_BRASIL.csv"
    target.write_text("x")
    assert builder.find_source(2022, tmp_path) == target


def test_combine_parts_sorts_and_keeps_years_not_rebuilt(tmp_path):
    def part(year: int, zone: str, votes: str):
        frame = builder.aggregate_frame(pd.DataFrame([_row(NR_ZONA=zone, QT_VOTOS_NOMINAIS_VALIDOS=votes)]), year)
        path = tmp_path / f"{year}.parquet"
        frame.to_parquet(path, index=False)
        return path

    old = tmp_path / "old.parquet"
    pd.concat(
        [pd.read_parquet(part(2018, "1", "1")), pd.read_parquet(part(2022, "1", "100"))], ignore_index=True
    ).to_parquet(old, index=False)
    new_2022 = part(2022, "2", "7")
    out = tmp_path / "out.parquet"
    builder.combine_parts([new_2022], old, [2022], out)
    result = pd.read_parquet(out)
    assert list(result["ano"]) == [2018, 2022]  # 2018 mantido; 2022 substituido (nao somado)
    assert list(result["nr_zona"]) == [1, 2] and list(result["votos"]) == [1, 7]
