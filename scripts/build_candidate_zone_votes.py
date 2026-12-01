#!/usr/bin/env python3
"""Gera data/curated/candidate_zone_votes.parquet a partir dos `votacao_candidato_munzona_<ano>_BRASIL.csv`.

Uma linha por (ano, turno, cargo, UF, municipio, zona, candidatura) com os votos nominais validos.
O `analytics.parquet` junta Governador, Senador e Deputados em 1 linha por candidato (para nao inflar
contagens de eleitos/candidatos), entao o detalhe por zona desses cargos vive nesta tabela separada.
Presidente, Prefeito e Vereador tambem entram, para a API ter uma unica fonte de votos por zona.

    python scripts/build_candidate_zone_votes.py --years 2018 2020 2022 2024 2026
    python scripts/build_candidate_zone_votes.py --years 2022 --merge   # refaz so 2022, mantem os demais

Os CSVs do TSE (ate ~4 GB) sao lidos em blocos e agregados aos poucos, sem carregar tudo em memoria.
"""
from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

DEFAULT_YEARS = [2018, 2020, 2022, 2024, 2026]
CHUNK_ROWS = 1_000_000
KEY_COLUMNS = ["ano", "turno", "uf", "cd_municipio", "nr_zona", "cd_cargo", "sq_candidato"]
OUTPUT_COLUMNS = [
    "ano", "turno", "uf", "cd_municipio", "nm_municipio", "nr_zona", "cd_cargo", "ds_cargo",
    "sq_candidato", "nr_candidato", "nm_urna_candidato", "sg_partido", "votos",
]
SOURCE_COLUMNS = {
    "NR_TURNO": "turno",
    "SG_UF": "uf",
    "CD_MUNICIPIO": "cd_municipio",
    "NM_MUNICIPIO": "nm_municipio",
    "NR_ZONA": "nr_zona",
    "CD_CARGO": "cd_cargo",
    "DS_CARGO": "ds_cargo",
    "SQ_CANDIDATO": "sq_candidato",
    "NR_CANDIDATO": "nr_candidato",
    "NM_URNA_CANDIDATO": "nm_urna_candidato",
    "SG_PARTIDO": "sg_partido",
    "QT_VOTOS_NOMINAIS_VALIDOS": "votos",
}
TEXT_COLUMNS = ["uf", "nm_municipio", "ds_cargo", "nm_urna_candidato", "sg_partido"]
ATTRIBUTE_COLUMNS = ["nm_municipio", "ds_cargo", "nr_candidato", "nm_urna_candidato", "sg_partido"]


def find_source(year: int, source_dir: Path) -> Path:
    candidates = [
        source_dir / str(year) / f"votacao_candidato_munzona_{year}_BRASIL.csv",
        source_dir / f"votacao_candidato_munzona_{year}_BRASIL.csv",
    ]
    for path in candidates:
        if path.exists():
            return path
    raise FileNotFoundError(f"CSV de votacao por municipio/zona de {year} nao encontrado em {source_dir}")


def _num(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series, errors="coerce")


def aggregate_frame(raw: pd.DataFrame, year: int) -> pd.DataFrame:
    """Normaliza um bloco do CSV e soma os votos por chave. Votos = QT_VOTOS_NOMINAIS_VALIDOS
    (mesma coluna usada no analytics.parquet)."""
    missing = [col for col in SOURCE_COLUMNS if col not in raw.columns]
    if missing:
        raise ValueError(f"colunas obrigatorias ausentes na votacao de {year}: {missing}")
    source = raw[list(SOURCE_COLUMNS)].rename(columns=SOURCE_COLUMNS)
    data: dict[str, pd.Series | int] = {"ano": year}
    for col in TEXT_COLUMNS:
        data[col] = source[col].fillna("").astype(str).str.strip()
    data["uf"] = data["uf"].str.upper()
    data["cd_municipio"] = _num(source["cd_municipio"]).map(lambda v: f"{int(v):05d}" if pd.notna(v) else "")
    for col in ("turno", "nr_zona", "cd_cargo", "sq_candidato", "nr_candidato"):
        data[col] = _num(source[col]).astype("Int64")
    data["votos"] = _num(source["votos"]).fillna(0).astype("int64")
    frame = pd.DataFrame(data)
    grouped = frame.groupby(KEY_COLUMNS, as_index=False, dropna=False).agg(
        {**{col: "first" for col in ATTRIBUTE_COLUMNS}, "votos": "sum"}
    )
    return grouped[OUTPUT_COLUMNS]


def build_year(csv_path: Path, year: int) -> pd.DataFrame:
    wanted = list(SOURCE_COLUMNS)
    parts = []
    reader = pd.read_csv(
        csv_path, sep=";", encoding="latin1", dtype=str, usecols=wanted, chunksize=CHUNK_ROWS,
    )
    for number, chunk in enumerate(reader, start=1):
        parts.append(aggregate_frame(chunk, year))
        print(f"[zone-votes] {year} bloco {number}: {len(parts[-1])} linhas agregadas", flush=True)
    merged = pd.concat(parts, ignore_index=True)
    # Uma chave pode atravessar blocos: soma de novo.
    merged = merged.groupby(KEY_COLUMNS, as_index=False, dropna=False).agg(
        {**{col: "first" for col in ATTRIBUTE_COLUMNS}, "votos": "sum"}
    )
    print(f"[zone-votes] {year}: {len(merged)} linhas ({csv_path.name})", flush=True)
    return merged[OUTPUT_COLUMNS]


def validate(frame: pd.DataFrame) -> list[str]:
    """Problemas que impedem publicar a tabela (lista vazia = ok)."""
    problems: list[str] = []
    dup = int(frame.duplicated(KEY_COLUMNS).sum())
    if dup:
        problems.append(f"{dup} chaves duplicadas (ano, turno, uf, municipio, zona, cargo, SQ)")
    missing = int(
        frame[["nr_zona", "sq_candidato", "turno", "cd_cargo"]].isna().any(axis=1).sum()
        + (frame["cd_municipio"] == "").sum()
        + (frame["uf"] == "").sum()
    )
    if missing:
        problems.append(f"{missing} linhas sem zona, SQ, turno, cargo, municipio ou UF")
    return problems


def combine_parts(part_files: list[Path], keep_from: Path | None, replaced_years: list[int], output: Path) -> None:
    """Junta as partes por ano (e os anos antigos do arquivo anterior, se --merge) com o DuckDB, que ordena
    e grava em disco sem carregar as ~27 milhoes de linhas em memoria."""
    import duckdb

    def quote(path: Path) -> str:
        return str(path).replace("'", "''")

    selects = [f"SELECT {', '.join(OUTPUT_COLUMNS)} FROM read_parquet('{quote(path)}')" for path in part_files]
    if keep_from is not None:
        years = ", ".join(str(int(y)) for y in replaced_years)
        selects.append(
            f"SELECT {', '.join(OUTPUT_COLUMNS)} FROM read_parquet('{quote(keep_from)}') WHERE ano NOT IN ({years})"
        )
    partial = output.with_name(output.name + ".part")
    con = duckdb.connect()
    con.execute(
        f"COPY (SELECT * FROM ({' UNION ALL '.join(selects)}) "
        "ORDER BY ano, turno, uf, cd_cargo, cd_municipio, nr_zona, sq_candidato) "
        f"TO '{quote(partial)}' (FORMAT PARQUET, COMPRESSION ZSTD)"
    )
    partial.replace(output)


def print_summary(output: Path) -> None:
    import duckdb

    rows = duckdb.connect().execute(
        "SELECT ano, ds_cargo, COUNT(*) AS linhas, COUNT(DISTINCT (uf, cd_municipio, nr_zona)) AS zonas, "
        f"SUM(votos) AS votos FROM read_parquet('{str(output).replace(chr(39), chr(39) * 2)}') GROUP BY 1, 2 ORDER BY 1, 2"
    ).fetchall()
    for row in rows:
        print(f"[zone-votes] {row}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--years", type=int, nargs="+", default=DEFAULT_YEARS)
    parser.add_argument("--source-dir", default="data/raw")
    parser.add_argument("--output", default="data/curated/candidate_zone_votes.parquet")
    parser.add_argument("--parts-dir", default="data/curated/.zone_votes_parts", help="Uma parte parquet por ano.")
    parser.add_argument("--reuse-parts", action="store_true", help="Reaproveita partes ja geradas (retomar uma execucao).")
    parser.add_argument("--merge", action="store_true", help="Mantem os anos ja existentes no arquivo de saida.")
    args = parser.parse_args()

    output = Path(args.output)
    parts_dir = Path(args.parts_dir)
    parts_dir.mkdir(parents=True, exist_ok=True)
    sources = {year: find_source(year, Path(args.source_dir)) for year in args.years}

    part_files: list[Path] = []
    for year, path in sources.items():
        part = parts_dir / f"{year}.parquet"
        if not (args.reuse_parts and part.exists()):
            frame = build_year(path, year)
            problems = validate(frame)
            if problems:
                raise SystemExit(f"[zone-votes] validacao de {year} falhou: " + "; ".join(problems))
            partial = part.with_name(part.name + ".part")
            frame.to_parquet(partial, index=False, compression="zstd")
            partial.replace(part)
            del frame
        part_files.append(part)

    output.parent.mkdir(parents=True, exist_ok=True)
    keep_from = output if args.merge and output.exists() else None
    combine_parts(part_files, keep_from, args.years, output)
    print_summary(output)
    print(f"[zone-votes] -> {output} ({output.stat().st_size // (1024 * 1024)} MB)")


if __name__ == "__main__":
    main()
