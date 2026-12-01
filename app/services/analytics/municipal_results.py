"""Resultado de uma disputa por municipio (GET /v1/analytics/resultado-municipios) e por UF (/resultado-ufs).

Alimenta o mapa coropletico do site: para cada municipio de uma UF, quem liderou a votacao do cargo
e por quanto. A fonte depende do cargo:

- Presidente, Prefeito e Vereador tem linhas por municipio no `analytics` (todos os anos);
- Governador, Senador e Deputados estao compactados no `analytics` (sem municipio). O detalhe municipal
  vem de `candidate_zone_votes.parquet` (2018 em diante), somando as zonas.

Os percentuais sao sobre os votos nominais validos do municipio (esta base nao tem brancos e nulos).
"""
from __future__ import annotations

import unicodedata
from typing import Any, Iterable, NamedTuple

import pandas as pd

from app.domain.municipios import lookup_municipio
from app.services.analytics.common import MUNICIPAL_CARGOS

# Mesmos cargos de scripts/merge_curated_year.py::COMPACT_CARGOS.
COMPACT_CARGOS = frozenset(
    {"GOVERNADOR", "SENADOR", "DEPUTADO FEDERAL", "DEPUTADO ESTADUAL", "DEPUTADO DISTRITAL"}
)
MUNICIPAL_RESULT_CARGOS = COMPACT_CARGOS | {"PRESIDENTE", "PREFEITO", "VEREADOR"}


def normalize_cargo(value: object) -> str:
    text = unicodedata.normalize("NFKD", str(value or "").strip())
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    return " ".join(text.upper().split())


def _fold(text: str) -> str:
    return normalize_cargo(text)


class VoteRow(NamedTuple):
    """Votos de um candidato em um municipio e turno, ja somados entre as zonas."""

    cd_municipio: object
    nome: str | None
    turno: int | None
    sq: str | None
    numero: int | None
    nome_urna: str | None
    partido: str | None
    situacao: str | None
    votos: int | None


def build_municipal_results(
    rows: Iterable[tuple], *, uf: str, top_n: int, with_status: bool
) -> list[dict[str, Any]]:
    """Agrupa por municipio, escolhe o turno de referencia (o ultimo com votos) e ranqueia."""
    lookups: dict[tuple[object, str | None], dict[str, str | None]] = {}
    grouped: dict[str, dict[int, list[VoteRow]]] = {}
    names: dict[str, str | None] = {}
    for raw in rows:
        row = VoteRow(*raw)
        if row.turno is None or row.votos is None:
            continue
        cache_key = (row.cd_municipio, row.nome)
        if cache_key not in lookups:
            lookups[cache_key] = lookup_municipio(uf, row.cd_municipio, row.nome)
        info = lookups[cache_key]
        code = info["cd_municipio"]
        if not code:
            continue
        names.setdefault(code, info["nome"] or row.nome)
        grouped.setdefault(code, {}).setdefault(int(row.turno), []).append(row)

    items: list[dict[str, Any]] = []
    for code, rounds in grouped.items():
        turno = max(rounds)
        entries = sorted(
            rounds[turno],
            key=lambda r: (-int(r.votos or 0), r.numero if r.numero is not None else 10**9, r.nome_urna or ""),
        )
        total = sum(int(r.votos or 0) for r in entries)
        if total <= 0:
            continue
        shares = [int(r.votos or 0) / total * 100 for r in entries]
        margin = round(shares[0] - shares[1], 4) if len(entries) >= 2 else None
        candidates = [
            {
                "sq_candidato": r.sq,
                "numero": r.numero,
                "nome_urna": r.nome_urna,
                "partido": r.partido,
                "situacao": r.situacao if with_status else None,
                "votos": int(r.votos or 0),
                "percentual": round(share, 4),
            }
            for r, share in list(zip(entries, shares))[:top_n]
        ]
        info = lookup_municipio(uf, code, None)
        items.append(
            {
                "cd_municipio": code,
                "cd_municipio_ibge": info["cd_municipio_ibge"],
                "nome": names.get(code) or code,
                "turno_referencia": turno,
                "total_votos_nominais": total,
                "margem_pp": margin,
                "candidatos": candidates,
            }
        )
    items.sort(key=lambda item: (_fold(item["nome"]), item["cd_municipio"]))
    return items


class MunicipalResultsMixin:
    """`municipal_results` e igual nos dois motores; cada um fornece `_municipal_vote_rows`."""

    def _municipal_vote_rows(self, *, ano: int, cargo: str, uf: str, turno: int | None) -> list[tuple]:
        raise NotImplementedError

    def municipal_results(
        self, *, ano: int, cargo: str, uf: str, turno: int | None = None, top_n: int = 3
    ) -> dict[str, Any]:
        cargo_key = normalize_cargo(cargo)
        uf_key = str(uf or "").strip().upper()
        rows = self._municipal_vote_rows(ano=int(ano), cargo=cargo_key, uf=uf_key, turno=turno)
        items = build_municipal_results(
            rows, uf=uf_key, top_n=top_n, with_status=cargo_key in MUNICIPAL_CARGOS
        )
        return {
            "ano": int(ano),
            "cargo": cargo_key.title(),
            "uf": uf_key,
            "turno": turno,
            "top_n": top_n,
            "total": len(items),
            "items": items,
        }


class DuckDBMunicipalResultsMixin(MunicipalResultsMixin):
    def _municipal_vote_rows(self, *, ano: int, cargo: str, uf: str, turno: int | None) -> list[tuple]:
        if cargo in COMPACT_CARGOS:
            if not getattr(self, "_has_candidate_zone_votes", False):
                return []
            sql = (
                "SELECT CAST(cd_municipio AS VARCHAR), MAX(CAST(nm_municipio AS VARCHAR)), turno, "
                "CAST(sq_candidato AS VARCHAR), nr_candidato, CAST(nm_urna_candidato AS VARCHAR), "
                "MAX(CAST(sg_partido AS VARCHAR)), CAST(NULL AS VARCHAR), SUM(votos) "
                "FROM candidate_zone_votes "
                "WHERE ano = ? AND UPPER(TRIM(CAST(ds_cargo AS VARCHAR))) = ? AND UPPER(TRIM(CAST(uf AS VARCHAR))) = ?"
            )
            params: list = [ano, cargo, uf]
            if turno is not None:
                sql += " AND turno = ?"
                params.append(turno)
            sql += " GROUP BY 1, 3, 4, 5, 6"
            return self._rows(sql, params)

        col_ano = self._pick_col(["ANO_ELEICAO", "NR_ANO_ELEICAO"])
        col_turno = self._pick_col(["NR_TURNO", "CD_TURNO", "DS_TURNO"])
        col_cargo = self._pick_col(["DS_CARGO", "DS_CARGO_D"])
        col_uf = self._pick_col(["SG_UF"])
        col_cd = self._pick_col(["CD_MUNICIPIO"])
        col_votes = self._pick_col(["QT_VOTOS_NOMINAIS_VALIDOS", "NR_VOTACAO_NOMINAL", "QT_VOTOS_NOMINAIS"])
        col_sq = self._pick_col(["SQ_CANDIDATO"])
        col_nr = self._pick_col(["NR_CANDIDATO"])
        col_urna = self._pick_col(["NM_URNA_CANDIDATO", "NM_CANDIDATO"])
        if not (col_ano and col_turno and col_cargo and col_uf and col_cd and col_votes):
            return []
        if not (col_sq or col_nr or col_urna):
            return []  # sem identificar o candidato os votos de todos colapsariam em um so
        col_mun = self._pick_col(["NM_UE", "NM_MUNICIPIO"])
        col_party = self._pick_col(["SG_PARTIDO"])
        col_sit = self._pick_col(["DS_SIT_TOT_TURNO"])
        turno_expr = (
            f"COALESCE(TRY_CAST({col_turno} AS BIGINT), "
            f"TRY_CAST(regexp_extract(CAST({col_turno} AS VARCHAR), '(\\d+)', 1) AS BIGINT))"
        )
        null_text = "CAST(NULL AS VARCHAR)"
        sql = (
            f"SELECT CAST({col_cd} AS VARCHAR), "
            f"{f'MAX(CAST({col_mun} AS VARCHAR))' if col_mun else null_text}, "
            f"{turno_expr}, "
            f"{f'CAST({col_sq} AS VARCHAR)' if col_sq else null_text}, "
            f"{f'TRY_CAST({col_nr} AS BIGINT)' if col_nr else 'CAST(NULL AS BIGINT)'}, "
            f"{f'CAST({col_urna} AS VARCHAR)' if col_urna else null_text}, "
            f"{f'MAX(CAST({col_party} AS VARCHAR))' if col_party else null_text}, "
            f"{f'MAX(CAST({col_sit} AS VARCHAR))' if col_sit and cargo in MUNICIPAL_CARGOS else null_text}, "
            f"CAST(COALESCE(SUM(TRY_CAST({col_votes} AS DOUBLE)), 0) AS BIGINT) "
            f"FROM analytics WHERE TRY_CAST({col_ano} AS BIGINT) = ? "
            f"AND UPPER(TRIM(CAST({col_cargo} AS VARCHAR))) = ? "
            f"AND UPPER(TRIM(CAST({col_uf} AS VARCHAR))) = ? AND {col_cd} IS NOT NULL"
        )
        params = [ano, cargo, uf]
        if turno is not None:
            sql += f" AND {turno_expr} = ?"
            params.append(turno)
        sql += " GROUP BY 1, 3, 4, 5, 6"
        return self._rows(sql, params)


def _py(value: object) -> Any:
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return None
    return value.item() if hasattr(value, "item") else value


class PandasMunicipalResultsMixin(MunicipalResultsMixin):
    def _municipal_vote_rows(self, *, ano: int, cargo: str, uf: str, turno: int | None) -> list[tuple]:
        if cargo in COMPACT_CARGOS:
            zone = getattr(self, "candidate_zone_votes_df", None)
            if zone is None or zone.empty:
                return []
            mask = (
                (pd.to_numeric(zone["ano"], errors="coerce") == ano)
                & (zone["ds_cargo"].fillna("").astype(str).map(normalize_cargo) == cargo)
                & (zone["uf"].fillna("").astype(str).str.strip().str.upper() == uf)
            )
            if turno is not None:
                mask &= pd.to_numeric(zone["turno"], errors="coerce") == turno
            scoped = zone[mask]
            frame = pd.DataFrame(
                {
                    "cd": scoped["cd_municipio"].astype(str),
                    "nome": scoped["nm_municipio"],
                    "turno": pd.to_numeric(scoped["turno"], errors="coerce"),
                    "sq": scoped["sq_candidato"].map(lambda v: None if pd.isna(v) else str(int(v))),
                    "nr": pd.to_numeric(scoped["nr_candidato"], errors="coerce"),
                    "urna": scoped["nm_urna_candidato"],
                    "partido": scoped["sg_partido"],
                    "sit": None,
                    "votos": pd.to_numeric(scoped["votos"], errors="coerce").fillna(0),
                }
            )
            return self._pandas_group_rows(frame)

        col_ano = self._pick_col(["ANO_ELEICAO", "NR_ANO_ELEICAO"])
        col_turno = self._pick_col(["NR_TURNO", "CD_TURNO", "DS_TURNO"])
        col_cargo = self._pick_col(["DS_CARGO", "DS_CARGO_D"])
        col_uf = self._pick_col(["SG_UF"])
        col_cd = self._pick_col(["CD_MUNICIPIO"])
        col_votes = self._pick_col(["QT_VOTOS_NOMINAIS_VALIDOS", "NR_VOTACAO_NOMINAL", "QT_VOTOS_NOMINAIS"])
        col_sq = self._pick_col(["SQ_CANDIDATO"])
        col_nr = self._pick_col(["NR_CANDIDATO"])
        col_urna = self._pick_col(["NM_URNA_CANDIDATO", "NM_CANDIDATO"])
        if not (col_ano and col_turno and col_cargo and col_uf and col_cd and col_votes):
            return []
        if not (col_sq or col_nr or col_urna):
            return []
        df = self.dataframe
        mask = (
            (pd.to_numeric(df[col_ano], errors="coerce") == ano)
            & (df[col_cargo].fillna("").astype(str).map(normalize_cargo) == cargo)
            & (df[col_uf].fillna("").astype(str).str.strip().str.upper() == uf)
            & df[col_cd].notna()
        )
        turnos = self._extract_turno(df[col_turno])
        if turno is not None:
            mask &= turnos == turno
        scoped = df[mask]
        col_mun = self._pick_col(["NM_UE", "NM_MUNICIPIO"])
        col_party = self._pick_col(["SG_PARTIDO"])
        col_sit = self._pick_col(["DS_SIT_TOT_TURNO"])
        frame = pd.DataFrame(
            {
                "cd": scoped[col_cd].astype(str),
                "nome": scoped[col_mun] if col_mun else None,
                "turno": pd.to_numeric(turnos[mask], errors="coerce"),
                "sq": scoped[col_sq].map(lambda v: None if pd.isna(v) else str(v)) if col_sq else None,
                "nr": pd.to_numeric(scoped[col_nr], errors="coerce") if col_nr else None,
                "urna": scoped[col_urna] if col_urna else None,
                "partido": scoped[col_party] if col_party else None,
                "sit": scoped[col_sit] if col_sit and cargo in MUNICIPAL_CARGOS else None,
                "votos": pd.to_numeric(scoped[col_votes], errors="coerce").fillna(0),
            }
        )
        return self._pandas_group_rows(frame)

    @staticmethod
    def _pandas_group_rows(frame: pd.DataFrame) -> list[tuple]:
        if frame.empty:
            return []
        grouped = frame.groupby(["cd", "turno", "sq", "nr", "urna"], dropna=False, sort=False).agg(
            nome=("nome", "max"), partido=("partido", "max"), sit=("sit", "max"), votos=("votos", "sum")
        )
        out: list[tuple] = []
        for (cd, turno, sq, nr, urna), row in grouped.iterrows():
            nr_value, turno_value = _py(nr), _py(turno)
            out.append(
                (
                    _py(cd),
                    _py(row["nome"]),
                    int(turno_value) if turno_value is not None else None,
                    _py(sq),
                    int(nr_value) if nr_value is not None else None,
                    _py(urna),
                    _py(row["partido"]),
                    _py(row["sit"]),
                    int(row["votos"]),
                )
            )
        return out


# ---------------------------------------------------------------------------------------------
# Resultado por UF (GET /v1/analytics/resultado-ufs): nivel Brasil do mapa. So cargos de disputa
# estadual/nacional em que "quem liderou na UF" faz sentido.
# ---------------------------------------------------------------------------------------------
UF_RESULT_CARGOS = frozenset({"PRESIDENTE", "GOVERNADOR", "SENADOR"})


def build_uf_results(rows: Iterable[tuple], *, top_n: int) -> list[dict[str, Any]]:
    """rows: (uf, turno, sq, numero, nome_urna, partido, votos), ja somados. Ultimo turno de cada UF."""
    grouped: dict[str, dict[int, list[tuple]]] = {}
    for uf, turno, sq, numero, urna, partido, votos in rows:
        if not uf or turno is None or votos is None:
            continue
        grouped.setdefault(str(uf).strip().upper(), {}).setdefault(int(turno), []).append(
            (sq, numero, urna, partido, int(votos))
        )
    items: list[dict[str, Any]] = []
    for uf, rounds in grouped.items():
        turno = max(rounds)
        entries = sorted(rounds[turno], key=lambda e: (-e[4], e[1] if e[1] is not None else 10**9, e[2] or ""))
        total = sum(e[4] for e in entries)
        if total <= 0:
            continue
        shares = [e[4] / total * 100 for e in entries]
        items.append(
            {
                "uf": uf,
                "turno_referencia": turno,
                "total_votos_nominais": total,
                "margem_pp": round(shares[0] - shares[1], 4) if len(entries) >= 2 else None,
                "candidatos": [
                    {
                        "sq_candidato": e[0], "numero": e[1], "nome_urna": e[2], "partido": e[3],
                        "situacao": None, "votos": e[4], "percentual": round(share, 4),
                    }
                    for e, share in list(zip(entries, shares))[:top_n]
                ],
            }
        )
    items.sort(key=lambda item: item["uf"])
    return items


class UFResultsMixin:
    def _uf_vote_rows(self, *, ano: int, cargo: str, turno: int | None) -> list[tuple]:
        raise NotImplementedError

    def uf_results(self, *, ano: int, cargo: str, turno: int | None = None, top_n: int = 3) -> dict[str, Any]:
        cargo_key = normalize_cargo(cargo)
        items = build_uf_results(self._uf_vote_rows(ano=int(ano), cargo=cargo_key, turno=turno), top_n=top_n)
        return {"ano": int(ano), "cargo": cargo_key.title(), "turno": turno, "top_n": top_n, "total": len(items), "items": items}


class DuckDBUFResultsMixin(UFResultsMixin):
    def _uf_vote_rows(self, *, ano: int, cargo: str, turno: int | None) -> list[tuple]:
        col_ano = self._pick_col(["ANO_ELEICAO", "NR_ANO_ELEICAO"])
        col_turno = self._pick_col(["NR_TURNO", "CD_TURNO", "DS_TURNO"])
        col_cargo = self._pick_col(["DS_CARGO", "DS_CARGO_D"])
        col_uf = self._pick_col(["SG_UF"])
        col_votes = self._pick_col(["QT_VOTOS_NOMINAIS_VALIDOS", "NR_VOTACAO_NOMINAL", "QT_VOTOS_NOMINAIS"])
        col_sq = self._pick_col(["SQ_CANDIDATO"])
        col_nr = self._pick_col(["NR_CANDIDATO"])
        col_urna = self._pick_col(["NM_URNA_CANDIDATO", "NM_CANDIDATO"])
        if not (col_ano and col_turno and col_cargo and col_uf and col_votes) or not (col_sq or col_nr or col_urna):
            return []
        col_party = self._pick_col(["SG_PARTIDO"])
        turno_expr = (
            f"COALESCE(TRY_CAST({col_turno} AS BIGINT), "
            f"TRY_CAST(regexp_extract(CAST({col_turno} AS VARCHAR), '(\\d+)', 1) AS BIGINT))"
        )
        null_text = "CAST(NULL AS VARCHAR)"
        sql = (
            f"SELECT UPPER(TRIM(CAST({col_uf} AS VARCHAR))), {turno_expr}, "
            f"{f'CAST({col_sq} AS VARCHAR)' if col_sq else null_text}, "
            f"{f'TRY_CAST({col_nr} AS BIGINT)' if col_nr else 'CAST(NULL AS BIGINT)'}, "
            f"{f'CAST({col_urna} AS VARCHAR)' if col_urna else null_text}, "
            f"{f'MAX(CAST({col_party} AS VARCHAR))' if col_party else null_text}, "
            f"CAST(COALESCE(SUM(TRY_CAST({col_votes} AS DOUBLE)), 0) AS BIGINT) "
            f"FROM analytics WHERE TRY_CAST({col_ano} AS BIGINT) = ? "
            f"AND UPPER(TRIM(CAST({col_cargo} AS VARCHAR))) = ?"
        )
        params: list = [ano, cargo]
        if turno is not None:
            sql += f" AND {turno_expr} = ?"
            params.append(turno)
        sql += " GROUP BY 1, 2, 3, 4, 5"
        return self._rows(sql, params)


class PandasUFResultsMixin(UFResultsMixin):
    def _uf_vote_rows(self, *, ano: int, cargo: str, turno: int | None) -> list[tuple]:
        col_ano = self._pick_col(["ANO_ELEICAO", "NR_ANO_ELEICAO"])
        col_turno = self._pick_col(["NR_TURNO", "CD_TURNO", "DS_TURNO"])
        col_cargo = self._pick_col(["DS_CARGO", "DS_CARGO_D"])
        col_uf = self._pick_col(["SG_UF"])
        col_votes = self._pick_col(["QT_VOTOS_NOMINAIS_VALIDOS", "NR_VOTACAO_NOMINAL", "QT_VOTOS_NOMINAIS"])
        col_sq = self._pick_col(["SQ_CANDIDATO"])
        col_nr = self._pick_col(["NR_CANDIDATO"])
        col_urna = self._pick_col(["NM_URNA_CANDIDATO", "NM_CANDIDATO"])
        if not (col_ano and col_turno and col_cargo and col_uf and col_votes) or not (col_sq or col_nr or col_urna):
            return []
        df = self.dataframe
        mask = (pd.to_numeric(df[col_ano], errors="coerce") == ano) & (
            df[col_cargo].fillna("").astype(str).map(normalize_cargo) == cargo
        )
        turnos = self._extract_turno(df[col_turno])
        if turno is not None:
            mask &= turnos == turno
        scoped = df[mask]
        col_party = self._pick_col(["SG_PARTIDO"])
        frame = pd.DataFrame(
            {
                "uf": scoped[col_uf].fillna("").astype(str).str.strip().str.upper(),
                "turno": pd.to_numeric(turnos[mask], errors="coerce"),
                "sq": scoped[col_sq].map(lambda v: None if pd.isna(v) else str(v)) if col_sq else None,
                "nr": pd.to_numeric(scoped[col_nr], errors="coerce") if col_nr else None,
                "urna": scoped[col_urna] if col_urna else None,
                "partido": scoped[col_party] if col_party else None,
                "votos": pd.to_numeric(scoped[col_votes], errors="coerce").fillna(0),
            }
        )
        if frame.empty:
            return []
        grouped = frame.groupby(["uf", "turno", "sq", "nr", "urna"], dropna=False, sort=False).agg(
            partido=("partido", "max"), votos=("votos", "sum")
        )
        out: list[tuple] = []
        for (uf, turno_value, sq, nr, urna), row in grouped.iterrows():
            nr_value, t_value = _py(nr), _py(turno_value)
            out.append((_py(uf), int(t_value) if t_value is not None else None, _py(sq),
                        int(nr_value) if nr_value is not None else None, _py(urna), _py(row["partido"]), int(row["votos"])))
        return out
