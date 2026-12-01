from __future__ import annotations

from dataclasses import dataclass, field
import json
import re
from pathlib import Path
from typing import Any, Iterable

import pandas as pd

from app.services.candidate_history_mixin import CandidateHistoryMixin

from app.services.analytics.common import (
    COR_RACA_CATEGORY_LABELS,
    COR_RACA_CATEGORY_ORDER,
    MUNICIPAL_CARGOS,
    SINGLE_SEAT_CARGOS,
    UF_TO_MACROREGIAO,
    VALID_UF_CODES,
    _impact_category,
    _safe_percent,
    logger,
)
from app.domain.municipios import lookup_municipio
from app.services.analytics.electorate import compute_electorate_profile, empty_electorate_profile
from app.services.analytics.mixins import AnalyticsSupportMixin
from app.services.analytics.municipal_results import PandasMunicipalResultsMixin, PandasUFResultsMixin
from app.services.photos import PHOTO_INDEX_FILENAME, CandidatePhotoIndex
from app.core.config import settings

@dataclass
class AnalyticsService(PandasMunicipalResultsMixin, PandasUFResultsMixin, AnalyticsSupportMixin, CandidateHistoryMixin):
    dataframe: pd.DataFrame
    default_top_n: int
    max_top_n: int
    _source_path: Path | None = field(default=None, init=False, repr=False)
    electorate_profile_df: pd.DataFrame | None = field(default=None, init=False, repr=False)
    candidate_zone_votes_df: pd.DataFrame | None = field(default=None, init=False, repr=False)
    photo_index: CandidatePhotoIndex | None = field(default=None, init=False, repr=False)
    _official_prefeito_totals_cache: dict[int, dict[str, int]] = field(default_factory=dict, init=False, repr=False)
    _zone_geometry_index_cache: dict[str, object] | None = field(default=None, init=False, repr=False)
    _municipality_coord_index_cache: dict[str, tuple[float, float]] | None = field(default=None, init=False, repr=False)

    @classmethod
    def from_csv(
        cls,
        file_path: str,
        default_top_n: int,
        max_top_n: int,
        separator: str = ",",
        encoding: str = "utf-8",
    ) -> "AnalyticsService":
        df = pd.read_csv(file_path, sep=separator, encoding=encoding, low_memory=False)
        service = cls(df, default_top_n=default_top_n, max_top_n=max_top_n)
        service._source_path = Path(file_path)
        return service

    @classmethod
    def from_file(
        cls,
        file_path: str,
        default_top_n: int,
        max_top_n: int,
        separator: str = ",",
        encoding: str = "utf-8",
    ) -> "AnalyticsService":
        suffix = Path(file_path).suffix.lower()
        if suffix == ".parquet":
            try:
                df = pd.read_parquet(file_path)
            except ImportError as exc:
                raise RuntimeError(
                    "Leitura parquet requer engine instalada (ex.: pyarrow)."
                ) from exc
            service = cls(df, default_top_n=default_top_n, max_top_n=max_top_n)
            service._source_path = Path(file_path)
            profile_path = Path(file_path).with_name("electorate_profile.parquet")
            if profile_path.exists():
                service.electorate_profile_df = pd.read_parquet(profile_path)
            zone_votes_path = Path(file_path).with_name("candidate_zone_votes.parquet")
            if zone_votes_path.exists():
                service.candidate_zone_votes_df = pd.read_parquet(zone_votes_path)
            service.photo_index = CandidatePhotoIndex.from_file(
                Path(file_path).with_name(PHOTO_INDEX_FILENAME), settings.photos_base_url, settings.photos_object_prefix
            )
            return service
        if suffix == ".csv":
            return cls.from_csv(
                file_path=file_path,
                default_top_n=default_top_n,
                max_top_n=max_top_n,
                separator=separator,
                encoding=encoding,
            )
        raise ValueError("Formato de analytics nao suportado. Use .csv ou .parquet.")

    def _pick_col(self, options: Iterable[str]) -> str | None:
        for col in options:
            if col in self.dataframe.columns:
                return col
        return None

    def _apply_filters(
        self,
        ano: int | None = None,
        turno: int | None = None,
        uf: str | None = None,
        cargo: str | None = None,
        partido: str | None = None,
        municipio: str | None = None,
        somente_eleitos: bool = False,
        columns: list[str] | None = None,
    ) -> pd.DataFrame:
        # Avoid cloning the whole dataset on every request; the chained filters
        # below already materialize new frames only where needed.
        df = self.dataframe
        normalized_uf = self._normalize_uf_filter(uf)
        col_ano = self._pick_col(["ANO_ELEICAO", "NR_ANO_ELEICAO"])
        col_turno = self._pick_col(["NR_TURNO", "CD_TURNO", "DS_TURNO"])
        col_uf = self._pick_col(["SG_UF"])
        col_cargo = self._pick_col(["DS_CARGO", "DS_CARGO_D"])
        col_partido = self._pick_col(["SG_PARTIDO"])
        col_municipio = self._pick_col(["NM_UE", "NM_MUNICIPIO"])
        col_situacao = self._pick_col(["DS_SIT_TOT_TURNO"])

        if ano is not None and col_ano:
            df = df[df[col_ano] == ano]
        if turno is not None and col_turno:
            turno_num = pd.to_numeric(df[col_turno], errors="coerce")
            turno_text = (
                df[col_turno]
                .astype(str)
                .str.extract(r"(\d+)", expand=False)
                .fillna("")
                .str.strip()
            )
            df = df[(turno_num == int(turno)).fillna(False) | (turno_text == str(int(turno))).fillna(False)]
        if normalized_uf and col_uf:
            df = df[df[col_uf].astype(str).str.upper() == normalized_uf]
        if cargo and col_cargo:
            df = df[df[col_cargo].astype(str).str.lower() == cargo.lower()]
        if partido and col_partido:
            df = df[df[col_partido].astype(str).str.upper().str.strip() == partido.upper().strip()]
        if municipio and col_municipio:
            municipio_norm = self._normalize_municipio_filter(municipio)
            col_municipio_norm = (
                df[col_municipio].astype(str).apply(self._normalize_municipio_filter)
            )
            df = df[col_municipio_norm == municipio_norm]
        if somente_eleitos and col_situacao:
            df = df[self._is_elected(df[col_situacao])]
        if columns:
            available = [col for col in dict.fromkeys(columns) if col in df.columns]
            if available:
                df = df.loc[:, available]
        return df

    def resolve_municipal_scope(
        self,
        *,
        candidate_id: str,
        year: int | None,
        office: str | None,
        round_filter: int | None,
        state: str | None = None,
        municipality: str | None = None,
        trace_id: str | None = None,
    ) -> dict[str, object]:
        requested_uf = (state or "").strip().upper() or None
        if requested_uf in {"BR", "BRASIL"}:
            requested_uf = None
        requested_municipio = self._normalize_municipio_filter(municipality) if municipality else None

        col_votes = self._pick_col(["QT_VOTOS_NOMINAIS_VALIDOS", "NR_VOTACAO_NOMINAL", "QT_VOTOS_NOMINAIS"])
        col_uf = self._pick_col(["SG_UF"])
        col_municipio = self._pick_col(["NM_UE", "NM_MUNICIPIO"])
        if not col_uf or not col_municipio:
            raise ValueError("Nao foi possivel inferir municipio para candidate_id no recorte informado.")

        scoped = self._apply_filters(
            ano=year,
            turno=round_filter,
            cargo=office,
            uf=requested_uf,
            municipio=requested_municipio,
        )
        candidate_rows = scoped[self._candidate_mask(scoped, candidate_id)].copy()
        if candidate_rows.empty:
            raise ValueError("Nao foi possivel inferir municipio para candidate_id no recorte informado.")

        grouped = candidate_rows.assign(
            _uf=self._normalize_text(candidate_rows[col_uf]).str.upper().replace("", pd.NA),
            _municipio=self._normalize_text(candidate_rows[col_municipio]).apply(self._normalize_municipio_filter).replace("", pd.NA),
            _votes=(
                pd.to_numeric(candidate_rows[col_votes], errors="coerce").fillna(0)
                if col_votes
                else pd.Series([0.0] * len(candidate_rows), index=candidate_rows.index)
            ),
        ).dropna(subset=["_uf", "_municipio"])
        if grouped.empty:
            raise ValueError("Nao foi possivel inferir municipio para candidate_id no recorte informado.")

        by_scope = (
            grouped.groupby(["_uf", "_municipio"], as_index=False)
            .agg(qt_votos=("_votes", "sum"))
            .sort_values(["qt_votos", "_uf", "_municipio"], ascending=[False, True, True])
            .reset_index(drop=True)
        )
        used_uf = str(by_scope.iloc[0]["_uf"])
        used_municipio = str(by_scope.iloc[0]["_municipio"])
        disambiguation_applied = False
        if len(by_scope) > 1 and (requested_uf is None or requested_municipio is None):
            disambiguation_applied = True
            logger.warning(
                json.dumps(
                    {
                        "event": "resolve_municipal_scope_disambiguation",
                        "trace_id": trace_id or "n/a",
                        "candidate_id": str(candidate_id),
                        "ano": year,
                        "cargo": office,
                        "turno": round_filter,
                        "requested_uf": requested_uf,
                        "requested_municipio": requested_municipio,
                        "used_uf": used_uf,
                        "used_municipio": used_municipio,
                        "disambiguation_applied": True,
                        "candidates_considered": int(len(by_scope)),
                    },
                    ensure_ascii=False,
                )
            )

        inferred_uf = requested_uf is None and bool(used_uf)
        inferred_municipio = requested_municipio is None and bool(used_municipio)
        return {
            "requested_uf": requested_uf,
            "requested_municipio": requested_municipio,
            "used_uf": used_uf,
            "used_municipio": used_municipio,
            "inferred_geo": bool(inferred_uf or inferred_municipio),
            "inferred_uf": used_uf if inferred_uf else None,
            "inferred_municipio": used_municipio if inferred_municipio else None,
            "disambiguation_applied": disambiguation_applied,
        }

    def _aggregate_candidate_votes(self, df: pd.DataFrame) -> pd.DataFrame:
        col_ano = self._pick_col(["ANO_ELEICAO", "NR_ANO_ELEICAO"])
        col_votos = self._pick_col(["QT_VOTOS_NOMINAIS_VALIDOS", "NR_VOTACAO_NOMINAL", "QT_VOTOS_NOMINAIS"])
        if not col_ano or not col_votos or df.empty:
            return pd.DataFrame(columns=["year", "votes"])
        tmp = df.assign(
            year=pd.to_numeric(df[col_ano], errors="coerce"),
            votes=pd.to_numeric(df[col_votos], errors="coerce").fillna(0),
        ).dropna(subset=["year"])
        if tmp.empty:
            return pd.DataFrame(columns=["year", "votes"])
        return (
            tmp.groupby("year", as_index=False)
            .agg(votes=("votes", "sum"))
            .assign(year=lambda frame: frame["year"].astype(int), votes=lambda frame: frame["votes"].astype(int))
            .sort_values("year")
        )

    def filter_options(self) -> dict:
        col_ano = self._pick_col(["ANO_ELEICAO", "NR_ANO_ELEICAO"])
        col_uf = self._pick_col(["SG_UF"])
        col_cargo = self._pick_col(["DS_CARGO", "DS_CARGO_D"])

        anos: list[int] = []
        if col_ano:
            anos = sorted(
                pd.to_numeric(self.dataframe[col_ano], errors="coerce")
                .dropna()
                .astype(int)
                .unique()
                .tolist()
            )

        ufs: list[str] = []
        if col_uf:
            ufs = sorted(
                self.dataframe[col_uf]
                .dropna()
                .astype(str)
                .str.upper()
                .str.strip()
                .replace("", pd.NA)
                .dropna()
                .loc[lambda series: series.isin(VALID_UF_CODES)]
                .unique()
                .tolist()
            )

        cargos: list[str] = []
        if col_cargo:
            cargos = sorted(
                self.dataframe[col_cargo]
                .dropna()
                .astype(str)
                .str.strip()
                .replace("", pd.NA)
                .dropna()
                .unique()
                .tolist()
            )

        return {"anos": anos, "ufs": ufs, "cargos": cargos}

    def mayor_second_round(self, uf: str, ano: int | None = None) -> tuple[int | None, set[str] | None]:
        """(ano municipal, codigos TSE dos municipios da UF com 2o turno de Prefeito nesse ano)."""
        col_ano = self._pick_col(["ANO_ELEICAO", "NR_ANO_ELEICAO"])
        col_turno = self._pick_col(["NR_TURNO", "CD_TURNO", "DS_TURNO"])
        col_cargo = self._pick_col(["DS_CARGO", "DS_CARGO_D"])
        col_uf = self._pick_col(["SG_UF"])
        col_mun = self._pick_col(["NM_UE", "NM_MUNICIPIO"])
        if not (col_ano and col_turno and col_cargo and col_uf):
            return ano, None
        df = self.dataframe
        uf_key = str(uf).strip().upper()
        mayors = df[
            (df[col_cargo].fillna("").astype(str).str.strip().str.upper() == "PREFEITO")
            & (df[col_uf].fillna("").astype(str).str.strip().str.upper() == uf_key)
        ]
        years = pd.to_numeric(mayors[col_ano], errors="coerce")
        year = ano if ano is not None else (int(years.max()) if years.notna().any() else None)
        if year is None:
            return None, None
        scoped = mayors[years == int(year)]
        if scoped.empty:
            return year, None
        second = scoped[self._extract_turno(scoped[col_turno]) == 2]
        col_cd = "CD_MUNICIPIO" if "CD_MUNICIPIO" in second.columns else None
        codes: set[str] = set()
        for _, row in second.iterrows():
            code = lookup_municipio(uf_key, row[col_cd] if col_cd else None, row[col_mun] if col_mun else None)["cd_municipio"]
            if code:
                codes.add(code)
        return year, codes

    def overview(
        self,
        ano: int | None = None,
        turno: int | None = None,
        uf: str | None = None,
        cargo: str | None = None,
        municipio: str | None = None,
    ) -> dict:
        df = self._apply_filters(ano=ano, turno=turno, uf=uf, cargo=cargo, municipio=municipio)
        if turno is None:
            df = self._latest_vote_context_rows(df)
        if self._is_national_presidential_scope(cargo=cargo, uf=uf, municipio=municipio):
            df = self._dedupe_national_presidential_candidates(df)
        col_votos = self._pick_col(
            ["QT_VOTOS_NOMINAIS_VALIDOS", "NR_VOTACAO_NOMINAL", "QT_VOTOS_NOMINAIS"]
        )
        total_candidatos, total_eleitos = self._overview_candidate_counts(
            df, exclude_national_elected=cargo is None and bool(uf or municipio)
        )

        total_votos = None
        if col_votos:
            votos = pd.to_numeric(df[col_votos], errors="coerce").fillna(0)
            total_votos = int(votos.sum())

        return {
            "total_registros": int(len(df)),
            "total_candidatos": total_candidatos,
            "total_eleitos": total_eleitos,
            "total_votos_nominais": total_votos,
        }

    def top_candidates(
        self,
        ano: int | None = None,
        turno: int | None = None,
        uf: str | None = None,
        cargo: str | None = None,
        partido: str | None = None,
        municipio: str | None = None,
        top_n: int | None = None,
        page: int = 1,
        page_size: int | None = None,
        somente_eleitos: bool = False,
    ) -> dict:
        df = self._apply_filters(ano=ano, turno=turno, uf=uf, cargo=cargo, partido=partido, municipio=municipio)
        if turno is None:
            df = self._latest_vote_context_rows(df)
        col_candidate_key = self._pick_col(["SQ_CANDIDATO", "NR_CANDIDATO"])
        col_candidato = self._pick_col(["NM_CANDIDATO"])
        col_partido = self._pick_col(["SG_PARTIDO"])
        col_cargo = self._pick_col(["DS_CARGO", "DS_CARGO_D"])
        col_uf = self._pick_col(["SG_UF"])
        col_votos = self._pick_col(
            ["QT_VOTOS_NOMINAIS_VALIDOS", "NR_VOTACAO_NOMINAL", "QT_VOTOS_NOMINAIS"]
        )
        col_situacao = self._pick_col(["DS_SIT_TOT_TURNO"])

        if not col_candidato or not col_votos:
            effective_page_size = min(page_size or top_n or self.default_top_n, self.max_top_n)
            return {
                "top_n": effective_page_size,
                "page": page,
                "page_size": effective_page_size,
                "total": 0,
                "total_pages": 0,
                "items": [],
            }

        effective_page_size = min(page_size or top_n or self.default_top_n, self.max_top_n)
        df = df.assign(
            _votos=pd.to_numeric(df[col_votos], errors="coerce").fillna(0),
            _candidate_key=(
                self._normalize_text(df[col_candidate_key]).replace("", pd.NA)
                if col_candidate_key
                else self._normalize_text(df[col_candidato]).str.lower().replace("", pd.NA)
            ),
        )
        df = df.dropna(subset=["_candidate_key"]).copy()
        if somente_eleitos and col_situacao and col_situacao in df.columns:
            # Candidato eleito = alguma linha eleita (no ultimo turno, quando o turno nao e informado).
            elected_keys = set(df.loc[self._is_elected(df[col_situacao]), "_candidate_key"])
            df = df[df["_candidate_key"].isin(elected_keys)].copy()
        if df.empty:
            return {
                "top_n": effective_page_size,
                "page": page,
                "page_size": effective_page_size,
                "total": 0,
                "total_pages": 0,
                "items": [],
            }
        candidate_index = df.groupby("_candidate_key", sort=False).indices

        agg_spec: dict[str, str] = {"_votos": "sum", col_candidato: "first"}
        col_candidate_id = self._pick_col(["SQ_CANDIDATO", "NR_CANDIDATO"])
        if col_candidate_id:
            agg_spec[col_candidate_id] = "first"
        if col_partido:
            agg_spec[col_partido] = "first"
        if col_cargo:
            agg_spec[col_cargo] = "first"
        if col_situacao:
            agg_spec[col_situacao] = "first"

        grouped = df.groupby("_candidate_key", as_index=False).agg(agg_spec)
        if col_uf:
            uf_stats = (
                df.assign(_uf_norm=self._normalize_text(df[col_uf]).str.upper().replace("", pd.NA))
                .groupby("_candidate_key", as_index=False)
                .agg(_uf_count=("_uf_norm", "nunique"), _uf_first=("_uf_norm", "first"))
            )
            grouped = grouped.merge(uf_stats, on="_candidate_key", how="left")
            grouped.loc[:, "_uf_out"] = grouped["_uf_first"].where(grouped["_uf_count"].fillna(0).astype(int).eq(1))
        else:
            grouped.loc[:, "_uf_out"] = None

        grouped = grouped.assign(_candidato_sort=self._normalize_text(grouped[col_candidato]).str.lower())
        grouped = grouped.sort_values(["_votos", "_candidato_sort"], ascending=[False, True])
        total = int(len(grouped))
        total_pages = (total + effective_page_size - 1) // effective_page_size
        start = (page - 1) * effective_page_size
        end = start + effective_page_size
        grouped = grouped.iloc[start:end]

        out: list[dict] = []
        for _, row in grouped.iterrows():
            candidate_id = (
                str(row[col_candidate_id])
                if col_candidate_id and pd.notna(row[col_candidate_id]) and str(row[col_candidate_id]).strip()
                else str(row["_candidate_key"])
            )
            candidate_key = str(row["_candidate_key"])
            candidate_positions = candidate_index.get(candidate_key)
            if candidate_positions is None:
                continue
            candidate_rows = df.iloc[candidate_positions].copy()
            identity_payload = self._candidate_identity_payload(candidate_rows)
            turn_breakdown = self._candidate_vote_turn_breakdown(candidate_rows)
            out.append(
                {
                    "candidate_id": candidate_id,
                    "source_id": identity_payload["source_id"],
                    "canonical_candidate_id": identity_payload["canonical_candidate_id"],
                    "person_id": identity_payload["person_id"],
                    "turno_referencia": turn_breakdown["turno_referencia"],
                    "latest_vote_round": turn_breakdown["turno_referencia"],
                    "latest_vote_value": int(row["_votos"]),
                    "candidato": str(row[col_candidato]),
                    "partido": str(row[col_partido]) if col_partido else None,
                    "cargo": str(row[col_cargo]) if col_cargo else None,
                    "uf": str(row["_uf_out"]) if pd.notna(row["_uf_out"]) else None,
                    "votos": int(row["_votos"]),
                    "situacao": str(row[col_situacao]) if col_situacao else None,
                }
            )
        return {
            "top_n": effective_page_size,
            "page": page,
            "page_size": effective_page_size,
            "total": total,
            "total_pages": total_pages,
            "items": out,
        }

    def distribution(
        self,
        group_by: str,
        ano: int | None = None,
        turno: int | None = None,
        uf: str | None = None,
        cargo: str | None = None,
        municipio: str | None = None,
        somente_eleitos: bool = False,
    ) -> list[dict]:
        col_map = {
            "status": ["DS_SIT_TOT_TURNO"],
            "genero": ["DS_GENERO"],
            "instrucao": ["DS_GRAU_INSTRUCAO"],
            "cor_raca": ["DS_COR_RACA"],
            "estado_civil": ["DS_ESTADO_CIVIL"],
            "ocupacao": ["DS_OCUPACAO"],
            "cargo": ["DS_CARGO", "DS_CARGO_D"],
            "uf": ["SG_UF"],
            "partido": ["SG_PARTIDO"],
        }
        cols = col_map.get(group_by)
        if not cols:
            return []

        target_col = self._pick_col(cols)
        if not target_col:
            return []

        df = self._apply_filters(
            ano=ano,
            turno=turno,
            uf=uf,
            cargo=cargo,
            municipio=municipio,
            somente_eleitos=somente_eleitos,
        )
        if self._is_national_presidential_scope(cargo=cargo, uf=uf, municipio=municipio) and group_by != "uf":
            df = self._dedupe_national_presidential_candidates(df)
        labels = self._resolve_distribution_labels(df, group_by, target_col)
        counts = (
            labels
            .value_counts(dropna=False)
            .rename_axis("label")
            .reset_index(name="value")
        )
        total = float(counts["value"].sum()) or 1.0

        items = []
        for _, row in counts.iterrows():
            val = float(row["value"])
            items.append(
                {
                    "label": row["label"],
                    "value": val,
                    "percentage": round((val / total) * 100, 2),
                }
            )
        return self._filter_distribution_items(items)

    def cor_raca_comparativo(
        self,
        ano: int | None = None,
        turno: int | None = None,
        uf: str | None = None,
        cargo: str | None = None,
        municipio: str | None = None,
    ) -> dict:
        col_cor_raca = self._pick_col(["DS_COR_RACA"])
        col_situacao = self._pick_col(["DS_SIT_TOT_TURNO"])
        if not col_cor_raca:
            return {"items": []}

        df = self._apply_filters(
            ano=ano,
            turno=turno,
            uf=uf,
            cargo=cargo,
            municipio=municipio,
            somente_eleitos=False,
        )
        if df.empty:
            return {"items": []}

        categorias = df[col_cor_raca].apply(self._normalize_cor_raca_category)
        candidatos = categorias.value_counts()
        eleitos = (
            categorias[self._is_elected(df[col_situacao])]
            .value_counts()
            if col_situacao
            else pd.Series(dtype="int64")
        )

        valid_keys = [key for key in COR_RACA_CATEGORY_ORDER if key != "NAO_INFORMADO"]
        total_candidatos = int(sum(int(candidatos.get(key, 0)) for key in valid_keys))
        total_eleitos = int(sum(int(eleitos.get(key, 0)) for key in valid_keys))

        items: list[dict] = []
        for key in COR_RACA_CATEGORY_ORDER:
            if key == "NAO_INFORMADO":
                continue
            qtd_candidatos = int(candidatos.get(key, 0))
            qtd_eleitos = int(eleitos.get(key, 0))
            if qtd_candidatos == 0 and qtd_eleitos == 0:
                continue
            items.append(
                {
                    "categoria": COR_RACA_CATEGORY_LABELS[key],
                    "candidatos": qtd_candidatos,
                    "eleitos": qtd_eleitos,
                    "percentual_candidatos": round((qtd_candidatos / total_candidatos) * 100, 2)
                    if total_candidatos
                    else 0.0,
                    "percentual_eleitos": round((qtd_eleitos / total_eleitos) * 100, 2)
                    if total_eleitos
                    else 0.0,
                }
            )
        return {"items": items}

    def occupation_gender_distribution(
        self,
        ano: int | None = None,
        turno: int | None = None,
        uf: str | None = None,
        cargo: str | None = None,
        municipio: str | None = None,
        somente_eleitos: bool = False,
    ) -> list[dict]:
        col_ocupacao = self._pick_col(["DS_OCUPACAO"])
        col_genero = self._pick_col(["DS_GENERO"])
        if not col_ocupacao or not col_genero:
            return []

        df = self._apply_filters(
            ano=ano,
            turno=turno,
            uf=uf,
            cargo=cargo,
            municipio=municipio,
            somente_eleitos=somente_eleitos,
        )
        if df.empty:
            return []

        candidate_key = self._candidate_group_key(df, include_turno=False)
        if candidate_key is not None:
            occupation_labels = df[col_ocupacao].map(lambda value: self._normalize_distribution_label("ocupacao", value))
            gender_labels = df[col_genero].map(lambda value: self._normalize_distribution_label("genero", value))
            prepared = pd.DataFrame(
                {
                    "_candidate_key": candidate_key,
                    "ocupacao": occupation_labels,
                    "genero": gender_labels,
                },
                index=df.index,
            ).dropna(subset=["_candidate_key"])
            if not prepared.empty:
                ranked_occupation = prepared.assign(_is_known=(prepared["ocupacao"] != "N/A").astype(int))
                per_candidate_occupation = (
                    ranked_occupation.groupby(["_candidate_key", "ocupacao"], as_index=False)
                    .agg(_count=("ocupacao", "size"), _is_known=("_is_known", "max"))
                    .sort_values(["_candidate_key", "_is_known", "_count", "ocupacao"], ascending=[True, False, False, True])
                    .drop_duplicates(subset=["_candidate_key"], keep="first")
                    .loc[:, ["_candidate_key", "ocupacao"]]
                )

                ranked_gender = prepared.assign(_is_known=(prepared["genero"] != "N/A").astype(int))
                per_candidate_gender = (
                    ranked_gender.groupby(["_candidate_key", "genero"], as_index=False)
                    .agg(_count=("genero", "size"), _is_known=("_is_known", "max"))
                    .sort_values(["_candidate_key", "_is_known", "_count", "genero"], ascending=[True, False, False, True])
                    .drop_duplicates(subset=["_candidate_key"], keep="first")
                    .loc[:, ["_candidate_key", "genero"]]
                )

                resolved = per_candidate_occupation.merge(per_candidate_gender, on="_candidate_key", how="inner")
                resolved = resolved[(resolved["ocupacao"] != "N/A") & (resolved["genero"].isin(["MASCULINO", "FEMININO"]))]
                if not resolved.empty:
                    grouped = (
                        resolved.assign(
                            masculino=(resolved["genero"] == "MASCULINO"),
                            feminino=(resolved["genero"] == "FEMININO"),
                        )
                        .groupby("ocupacao", as_index=False)
                        .agg(masculino=("masculino", "sum"), feminino=("feminino", "sum"))
                        .astype({"masculino": int, "feminino": int})
                    )
                    grouped = grouped.sort_values(["masculino", "feminino", "ocupacao"], ascending=[False, False, True])
                    return [
                        {"ocupacao": str(row["ocupacao"]), "masculino": int(row["masculino"]), "feminino": int(row["feminino"])}
                        for _, row in grouped.iterrows()
                    ]

        prepared = pd.DataFrame(
            {
                "ocupacao": df[col_ocupacao].fillna("N/A").astype(str).str.strip().replace("", "N/A"),
                "genero": df[col_genero].fillna("").astype(str).str.strip().str.upper(),
            }
        )
        prepared = prepared.assign(
            masculino=(prepared["genero"].str.startswith("MASC") | (prepared["genero"] == "M")),
            feminino=(prepared["genero"].str.startswith("FEM") | (prepared["genero"] == "F")),
        )

        grouped = (
            prepared.groupby("ocupacao", as_index=False)
            .agg(masculino=("masculino", "sum"), feminino=("feminino", "sum"))
            .astype({"masculino": int, "feminino": int})
        )
        grouped = grouped[(grouped["ocupacao"] != "N/A") & ((grouped["masculino"] > 0) | (grouped["feminino"] > 0))]
        grouped = grouped.sort_values(["masculino", "feminino", "ocupacao"], ascending=[False, False, True])

        return [
            {"ocupacao": str(row["ocupacao"]), "masculino": int(row["masculino"]), "feminino": int(row["feminino"])}
            for _, row in grouped.iterrows()
        ]

    def age_stats(
        self,
        ano: int | None = None,
        turno: int | None = None,
        uf: str | None = None,
        cargo: str | None = None,
        municipio: str | None = None,
        somente_eleitos: bool = True,
    ) -> dict:
        df = self._apply_filters(
            ano=ano,
            turno=turno,
            uf=uf,
            cargo=cargo,
            municipio=municipio,
            somente_eleitos=somente_eleitos,
        )

        col_data_nasc = self._pick_col(["DT_NASCIMENTO"])
        col_idade = self._pick_col(["IDADE"])
        col_dt_eleicao = self._pick_col(["DT_ELEICAO"])
        if col_idade and col_idade in df.columns:
            idade = pd.to_numeric(df[col_idade], errors="coerce")
        elif col_data_nasc and col_dt_eleicao:
            nasc = pd.to_datetime(df[col_data_nasc], errors="coerce", dayfirst=True)
            eleicao = pd.to_datetime(df[col_dt_eleicao], errors="coerce", dayfirst=True)
            idade = ((eleicao - nasc).dt.days / 365.25).round(0)
        else:
            return {"media": None, "mediana": None, "minimo": None, "maximo": None, "desvio_padrao": None, "bins": []}

        idade = idade.dropna()
        if idade.empty:
            return {"media": None, "mediana": None, "minimo": None, "maximo": None, "desvio_padrao": None, "bins": []}

        labels = ["20-29", "30-39", "40-49", "50-59", "60-69", "70-79", "80-89"]
        idade_hist = idade[(idade >= 20) & (idade <= 89)]
        bins = [20, 30, 40, 50, 60, 70, 80, 90]
        faixa = pd.cut(idade_hist, bins=bins, labels=labels, right=False, include_lowest=True)
        counts = faixa.value_counts(sort=False)
        total = float(counts.sum()) or 1.0
        dist = [
            {
                "label": str(label),
                "value": float(counts.loc[label]),
                "percentage": round((float(counts.loc[label]) / total) * 100, 2),
            }
            for label in labels
        ]

        return {
            "media": round(float(idade.mean()), 2),
            "mediana": round(float(idade.median()), 2),
            "minimo": float(idade.min()),
            "maximo": float(idade.max()),
            "desvio_padrao": round(float(idade.std(ddof=0)), 2),
            "bins": dist,
        }

    def _aggregate_metric(self, df: pd.DataFrame, metric: str, group_cols: list[str]) -> pd.DataFrame | None:
        col_votos = self._pick_col(
            ["QT_VOTOS_NOMINAIS_VALIDOS", "NR_VOTACAO_NOMINAL", "QT_VOTOS_NOMINAIS"]
        )
        col_situacao = self._pick_col(["DS_SIT_TOT_TURNO"])

        if metric == "registros":
            out = df.groupby(group_cols, dropna=False).size().reset_index(name="value")
            return out

        if metric == "votos_nominais":
            if not col_votos:
                return None
            tmp = df.assign(_votos=pd.to_numeric(df[col_votos], errors="coerce").fillna(0))
            out = tmp.groupby(group_cols, dropna=False)["_votos"].sum().reset_index(name="value")
            return out

        # Candidaturas distintas (pessoa + ano + cargo + escopo), nao linhas por zona/turno.
        keys = self._candidate_unit_keys(df)
        if metric == "candidatos":
            if keys.isna().all():
                return None
            out = (
                df.assign(_key=keys)
                .groupby(group_cols, dropna=False)["_key"]
                .nunique(dropna=True)
                .reset_index(name="value")
            )
            return out

        if metric == "eleitos":
            if not col_situacao or keys.isna().all():
                return None
            elected = self._is_elected(df[col_situacao])
            out = (
                df.assign(_key=keys.where(elected))
                .groupby(group_cols, dropna=False)["_key"]
                .nunique(dropna=True)
                .reset_index(name="value")
            )
            return out

        return None

    def time_series(
        self,
        metric: str = "votos_nominais",
        turno: int | None = None,
        uf: str | None = None,
        cargo: str | None = None,
        municipio: str | None = None,
        somente_eleitos: bool = False,
    ) -> list[dict]:
        col_ano = self._pick_col(["ANO_ELEICAO", "NR_ANO_ELEICAO"])
        if not col_ano:
            return []

        df = self._apply_filters(
            ano=None,
            turno=turno,
            uf=uf,
            cargo=cargo,
            municipio=municipio,
            somente_eleitos=somente_eleitos,
        )
        tmp = df.assign(_ano=pd.to_numeric(df[col_ano], errors="coerce")).dropna(subset=["_ano"])
        if tmp.empty:
            return []

        agg = self._aggregate_metric(tmp, metric=metric, group_cols=["_ano"])
        if agg is None or agg.empty:
            return []

        agg = agg.sort_values("_ano")
        items: list[dict] = []
        for _, row in agg.iterrows():
            items.append({"ano": int(row["_ano"]), "value": float(row["value"])})
        return items

    def ranking(
        self,
        group_by: str = "partido",
        metric: str = "votos_nominais",
        ano: int | None = None,
        turno: int | None = None,
        uf: str | None = None,
        cargo: str | None = None,
        municipio: str | None = None,
        somente_eleitos: bool = False,
        top_n: int | None = None,
    ) -> list[dict]:
        group_map = {
            "candidato": ["NM_CANDIDATO", "NM_URNA_CANDIDATO"],
            "partido": ["SG_PARTIDO"],
            "cargo": ["DS_CARGO", "DS_CARGO_D"],
            "uf": ["SG_UF"],
        }
        options = group_map.get(group_by)
        if not options:
            return []
        col_group = self._pick_col(options)
        if not col_group:
            return []

        df = self._apply_filters(
            ano=ano,
            turno=turno,
            uf=uf,
            cargo=cargo,
            municipio=municipio,
            somente_eleitos=somente_eleitos,
        )
        if self._is_national_presidential_scope(cargo=cargo, uf=uf, municipio=municipio) and group_by != "uf":
            df = self._dedupe_national_presidential_candidates(df)
        agg = self._aggregate_metric(df, metric=metric, group_cols=[col_group])
        if agg is None or agg.empty:
            return []

        agg = agg.assign(
            **{
                col_group: agg[col_group]
                .fillna("N/A")
                .astype(str)
                .str.strip()
                .replace("", "N/A")
            }
        )
        agg = agg.groupby(col_group, as_index=False)["value"].sum()
        agg = agg.sort_values("value", ascending=False)
        n = min(top_n or self.default_top_n, self.max_top_n)
        agg = agg.head(n)
        total = float(agg["value"].sum()) or 1.0
        items: list[dict] = []
        for _, row in agg.iterrows():
            val = float(row["value"])
            items.append(
                {
                    "label": str(row[col_group]),
                    "value": val,
                    "percentage": round((val / total) * 100, 2),
                }
            )
        return items

    def uf_map(
        self,
        metric: str = "votos_nominais",
        ano: int | None = None,
        turno: int | None = None,
        cargo: str | None = None,
        municipio: str | None = None,
        somente_eleitos: bool = False,
    ) -> list[dict]:
        col_uf = self._pick_col(["SG_UF"])
        if not col_uf:
            return []
        df = self._apply_filters(
            ano=ano,
            turno=turno,
            uf=None,
            cargo=cargo,
            municipio=municipio,
            somente_eleitos=somente_eleitos,
        )
        agg = self._aggregate_metric(df, metric=metric, group_cols=[col_uf])
        if agg is None or agg.empty:
            return []

        agg = agg.assign(
            **{
                col_uf: agg[col_uf]
                .fillna("N/A")
                .astype(str)
                .str.upper()
                .str.strip()
                .replace("", "N/A")
            }
        )
        agg = agg.groupby(col_uf, as_index=False)["value"].sum().sort_values("value", ascending=False)
        total = float(agg["value"].sum()) or 1.0
        items: list[dict] = []
        for _, row in agg.iterrows():
            val = float(row["value"])
            items.append(
                {
                    "uf": str(row[col_uf]),
                    "value": val,
                    "percentage": round((val / total) * 100, 2),
                }
            )
        return items

    def polarizacao(
        self,
        uf: str | None = None,
        ano_governador: int | None = None,
        turno_governador: int | None = None,
        ano_municipal: int | None = None,
        turno_municipal: int | None = None,
        map_mode: str | None = None,
    ) -> dict:
        col_ano = self._pick_col(["ANO_ELEICAO", "NR_ANO_ELEICAO"])
        col_turno = self._pick_col(["NR_TURNO", "CD_TURNO", "DS_TURNO"])
        col_uf = self._pick_col(["SG_UF"])
        col_cargo = self._pick_col(["DS_CARGO", "DS_CARGO_D"])
        col_municipio = self._pick_col(["NM_UE", "NM_MUNICIPIO"])
        col_partido = self._pick_col(["SG_PARTIDO"])
        col_votos = self._pick_col(["QT_VOTOS_NOMINAIS_VALIDOS", "NR_VOTACAO_NOMINAL", "QT_VOTOS_NOMINAIS"])
        col_situacao = self._pick_col(["DS_SIT_TOT_TURNO"])

        required = [col_uf, col_cargo, col_partido, col_votos, col_situacao]
        if any(col is None for col in required):
            return {"federal": [], "municipal_brasil": [], "municipal_uf": []}

        # Keep the base frame shared; later operations build derived frames.
        base = self.dataframe
        base = base.assign(
            _uf=self._normalize_text(base[col_uf]).str.upper().replace("", pd.NA),
            _cargo=self._normalize_text(base[col_cargo]),
            _municipio=(
                self._normalize_text(base[col_municipio]).replace("", pd.NA)
                if col_municipio
                else pd.Series([pd.NA] * len(base), index=base.index)
            ),
            _partido=self._normalize_text(base[col_partido]).str.upper().replace("", pd.NA),
            _votos=pd.to_numeric(base[col_votos], errors="coerce").fillna(0).astype(int),
            _situacao=self._normalize_text(base[col_situacao]),
        )
        base = base.dropna(subset=["_uf", "_partido"]).copy()
        if base.empty:
            return {"federal": [], "municipal_brasil": [], "municipal_uf": []}
        base = base.assign(
            _is_eleito=self._is_elected(base["_situacao"]),
            _turno=(self._extract_turno(base[col_turno]) if col_turno else 0),
            _ano=(
                pd.to_numeric(base[col_ano], errors="coerce").astype("Int64")
                if col_ano
                else pd.Series([pd.NA] * len(base), index=base.index, dtype="Int64")
            ),
        )

        uf_filter = (uf or "").upper().strip()
        if uf_filter:
            base = base[base["_uf"] == uf_filter]

        def winner_rows(df: pd.DataFrame, unit_cols: list[str]) -> pd.DataFrame:
            if df.empty:
                return df
            ranked = df.sort_values(unit_cols + ["_is_eleito", "_turno", "_votos"], ascending=[True] * len(unit_cols) + [False, False, False])
            return ranked.drop_duplicates(subset=unit_cols, keep="first").copy()

        mode = (map_mode or "").strip().lower()
        should_build_federal = mode in ("", "statebygovernor")
        should_build_municipal = mode in ("", "municipalitybymayor")
        return_municipal_uf = mode == "" or (mode == "municipalitybymayor" and bool(uf_filter))
        return_municipal_brasil = mode == "" or (mode == "municipalitybymayor" and not bool(uf_filter))

        federal_items: list[dict] = []
        if should_build_federal:
            df_gov = base[base["_cargo"].str.upper() == "GOVERNADOR"].copy()
            if ano_governador is None and col_ano and not df_gov.empty:
                anos = df_gov["_ano"].dropna()
                if not anos.empty:
                    ano_governador = int(anos.max())
            if ano_governador is not None:
                df_gov = df_gov[df_gov["_ano"] == int(ano_governador)]
            if turno_governador is not None:
                df_gov = df_gov[df_gov["_turno"] == int(turno_governador)]
            gov_winners = winner_rows(df_gov, ["_uf"])

            federal_items = [
                {
                    "uf": str(row["_uf"]),
                    "partido": str(row["_partido"]),
                    "espectro": self._party_spectrum(str(row["_partido"])),
                    "votos": int(row["_votos"]),
                    "status": str(row["_situacao"]) if pd.notna(row["_situacao"]) else None,
                    "eleito": bool(row["_is_eleito"]),
                    "ano": int(row["_ano"]) if pd.notna(row["_ano"]) else None,
                    "turno": int(row["_turno"]) if pd.notna(row["_turno"]) else None,
                }
                for _, row in gov_winners.sort_values("_uf").iterrows()
            ]

        df_pref = base.iloc[0:0]
        if should_build_municipal:
            df_pref = base[base["_cargo"].str.upper() == "PREFEITO"].copy()
            if col_municipio:
                df_pref = df_pref.dropna(subset=["_municipio"])
            else:
                df_pref = df_pref.iloc[0:0]
            if ano_municipal is None and col_ano and not df_pref.empty:
                anos = df_pref["_ano"].dropna()
                if not anos.empty:
                    ano_municipal = int(anos.max())
            if ano_municipal is not None:
                df_pref = df_pref[df_pref["_ano"] == int(ano_municipal)]
            if turno_municipal is not None:
                df_pref = df_pref[df_pref["_turno"] == int(turno_municipal)]

        pref_winners = winner_rows(df_pref, ["_uf", "_municipio"])
        # Municipio sem prefeito eleito (eleicao anulada/pendente) nao tem "vencedor": a linha seria o
        # mais votado nao eleito. Vai para a lista propria e fica fora das contagens.
        no_result = pref_winners[~pref_winners["_is_eleito"]] if not pref_winners.empty else pref_winners
        pref_winners = pref_winners[pref_winners["_is_eleito"]] if not pref_winners.empty else pref_winners
        municipal_sem_resultado_items = [
            {
                "uf": str(row["_uf"]),
                "municipio": str(row["_municipio"]),
                "status": str(row["_situacao"]) if pd.notna(row["_situacao"]) and str(row["_situacao"]) else None,
                "ano": int(row["_ano"]) if pd.notna(row["_ano"]) else None,
                "turno": int(row["_turno"]) if pd.notna(row["_turno"]) else None,
            }
            for _, row in no_result.sort_values(["_uf", "_municipio"]).iterrows()
        ]
        if not pref_winners.empty:
            pref_winners = pref_winners.assign(_espectro=pref_winners["_partido"].apply(self._party_spectrum))
        else:
            pref_winners = pref_winners.assign(_espectro=pd.Series(dtype="object"))

        municipal_uf_items = []
        if return_municipal_uf:
            municipal_uf_items = [
                {
                    "uf": str(row["_uf"]),
                    "municipio": str(row["_municipio"]),
                    "partido": str(row["_partido"]),
                    "espectro": str(row["_espectro"]),
                    "votos": int(row["_votos"]),
                    "status": str(row["_situacao"]) if pd.notna(row["_situacao"]) else None,
                    "eleito": bool(row["_is_eleito"]),
                    "ano": int(row["_ano"]) if pd.notna(row["_ano"]) else None,
                    "turno": int(row["_turno"]) if pd.notna(row["_turno"]) else None,
                }
                for _, row in pref_winners.sort_values(["_uf", "_municipio"]).iterrows()
            ]

        municipal_brasil_items: list[dict] = []
        if return_municipal_brasil and not pref_winners.empty:
            total_prefeitos_por_uf = pref_winners.groupby("_uf")["_municipio"].count().to_dict()
            official_prefeito_totals = self._official_prefeito_totals_by_uf(ano_municipal)
            for uf_key, total_official in official_prefeito_totals.items():
                total_prefeitos_por_uf[uf_key] = max(int(total_official), int(total_prefeitos_por_uf.get(uf_key, 0)))
            agg = (
                pref_winners.groupby(["_uf", "_espectro"], as_index=False)
                .agg(
                    total_prefeitos=("_municipio", "count"),
                    votos_total=("_votos", "sum"),
                )
                .sort_values(["_uf", "total_prefeitos", "votos_total", "_espectro"], ascending=[True, False, False, True])
            )
            winners_by_uf = agg.drop_duplicates(subset=["_uf"], keep="first")
            partido_rep = (
                pref_winners.groupby(["_uf", "_partido"], as_index=False)
                .size()
                .rename(columns={"size": "total"})
                .sort_values(["_uf", "total", "_partido"], ascending=[True, False, True])
                .drop_duplicates(subset=["_uf"], keep="first")
                .set_index("_uf")
            )
            for _, row in winners_by_uf.sort_values("_uf").iterrows():
                uf_key = str(row["_uf"])
                municipal_brasil_items.append(
                    {
                        "uf": uf_key,
                        "espectro": str(row["_espectro"]),
                        "partido_representativo": (
                            str(partido_rep.loc[uf_key]["_partido"]) if uf_key in partido_rep.index else None
                        ),
                        "total_prefeitos": int(total_prefeitos_por_uf.get(uf_key, 0)),
                        "ano": int(ano_municipal) if ano_municipal is not None else None,
                    }
                )

        return {
            "federal": federal_items,
            "municipal_brasil": municipal_brasil_items,
            "municipal_uf": municipal_uf_items,
            "municipal_sem_resultado": municipal_sem_resultado_items if return_municipal_uf else [],
        }

    def candidate_summary(
        self,
        candidate_id: str,
        year: int | None = None,
        turno: int | None = None,
        state: str | None = None,
        office: str | None = None,
        municipio: str | None = None,
        live_photo_url: Any = None,
    ) -> dict:
        scoped = self._apply_filters(ano=year, uf=state, cargo=office, municipio=municipio)
        candidate_rows = scoped[self._candidate_mask(scoped, candidate_id)].copy()
        candidate_rows = self._single_candidate_rows(candidate_rows, year=year, state=state, office=office, municipio=municipio)
        if candidate_rows.empty:
            return {
                "candidate_id": str(candidate_id),
                "source_id": None,
                "nr_cpf_candidato": None,
                "canonical_candidate_id": None,
                "person_id": None,
                "name": "",
                "number": None,
                "party": None,
                "coalition": None,
                "office": office,
                "state": state.upper() if state else None,
                "mandates": 0,
                "status": None,
                "turno_referencia": None,
                "votos_primeiro_turno": None,
                "votos_segundo_turno": None,
                "votos_consolidados": None,
                "latest_election": {
                    "year": year or 0,
                    "turno_referencia": None,
                    "votes": 0,
                    "vote_share": 0.0,
                    "state_rank": None,
                },
            }

        col_name = self._pick_col(["NM_CANDIDATO", "NM_URNA_CANDIDATO"])
        col_number = self._pick_col(["NR_CANDIDATO"])
        col_party = self._pick_col(["SG_PARTIDO"])
        col_coalition = self._pick_col(["NM_COLIGACAO", "DS_COMPOSICAO_COLIGACAO"])
        col_office = self._pick_col(["DS_CARGO", "DS_CARGO_D"])
        col_state = self._pick_col(["SG_UF"])
        col_status = self._pick_col(["DS_SIT_TOT_TURNO"])
        col_year = self._pick_col(["ANO_ELEICAO", "NR_ANO_ELEICAO"])
        col_round = self._pick_col(["NR_TURNO", "CD_TURNO", "DS_TURNO"])
        col_votes = self._pick_col(["QT_VOTOS_NOMINAIS_VALIDOS", "NR_VOTACAO_NOMINAL", "QT_VOTOS_NOMINAIS"])

        candidate_rows = candidate_rows.assign(
            _year=(pd.to_numeric(candidate_rows[col_year], errors="coerce") if col_year else pd.Series(dtype=float)),
            _votes=(pd.to_numeric(candidate_rows[col_votes], errors="coerce").fillna(0) if col_votes else 0),
        )
        if col_year and candidate_rows["_year"].notna().any():
            latest_year = int(candidate_rows["_year"].max())
            latest_rows = candidate_rows[candidate_rows["_year"] == latest_year].copy()
        else:
            latest_year = int(year or 0)
            latest_rows = candidate_rows.copy()

        turn_breakdown = self._candidate_vote_turn_breakdown(latest_rows)
        requested_turno = int(turno) if turno is not None and int(turno) > 0 else None
        turno_referencia = requested_turno if requested_turno in {1, 2} else turn_breakdown["turno_referencia"]
        official_rows = latest_rows.copy()
        if turno_referencia is not None and col_round:
            official_rows = latest_rows[self._extract_turno(latest_rows[col_round]) == int(turno_referencia)].copy()
            if official_rows.empty:
                official_rows = latest_rows.copy()

        latest_votes = int(pd.to_numeric(official_rows["_votes"], errors="coerce").fillna(0).sum())
        consolidated_votes = int(pd.to_numeric(latest_rows["_votes"], errors="coerce").fillna(0).sum())
        latest_state = (
            str(self._normalize_text(official_rows[col_state]).replace("", pd.NA).dropna().iloc[0]).upper()
            if col_state and self._normalize_text(official_rows[col_state]).replace("", pd.NA).dropna().any()
            else (state.upper() if state else None)
        )
        latest_office = (
            str(self._normalize_text(official_rows[col_office]).replace("", pd.NA).dropna().iloc[0])
            if col_office and self._normalize_text(official_rows[col_office]).replace("", pd.NA).dropna().any()
            else office
        )
        # Presidente sem UF pedida: o recorte e o Brasil (ver duckdb_service).
        if self._is_national_presidential_scope(cargo=latest_office, uf=state, municipio=None):
            latest_state = None

        rank = None
        vote_share = 0.0
        if col_votes and col_year and latest_year:
            context = self._apply_filters(ano=latest_year, turno=turno_referencia, uf=latest_state, cargo=latest_office)
            total_votes = float(pd.to_numeric(context[col_votes], errors="coerce").fillna(0).sum()) if not context.empty else 0.0
            vote_share = round((latest_votes / total_votes) * 100, 4) if total_votes > 0 else 0.0
            if not context.empty:
                context = context.assign(
                    _votos=pd.to_numeric(context[col_votes], errors="coerce").fillna(0),
                    _candidate_key=(
                        self._normalize_text(context["SQ_CANDIDATO"])
                        if "SQ_CANDIDATO" in context.columns
                        else (
                            self._normalize_text(context["NR_CANDIDATO"])
                            if "NR_CANDIDATO" in context.columns
                            else self._normalize_text(context[col_name]).str.lower()
                        )
                    ),
                )
                ranking = (
                    context.groupby("_candidate_key", as_index=False)
                    .agg(votes=("_votos", "sum"))
                    .sort_values("votes", ascending=False)
                    .reset_index(drop=True)
                )
                cand_key = (
                    self._normalize_text(latest_rows["SQ_CANDIDATO"]).replace("", pd.NA).dropna().iloc[0]
                    if "SQ_CANDIDATO" in latest_rows.columns
                    and self._normalize_text(latest_rows["SQ_CANDIDATO"]).replace("", pd.NA).dropna().any()
                    else (
                        self._normalize_text(latest_rows["NR_CANDIDATO"]).replace("", pd.NA).dropna().iloc[0]
                        if "NR_CANDIDATO" in latest_rows.columns
                        and self._normalize_text(latest_rows["NR_CANDIDATO"]).replace("", pd.NA).dropna().any()
                        else self._normalize_text(latest_rows[col_name]).str.lower().iloc[0]
                    )
                )
                matches = ranking[ranking["_candidate_key"] == cand_key]
                if not matches.empty:
                    rank = int(matches.index[0]) + 1

        mandates = 0
        if col_status and col_year:
            elected_per_year = (
                candidate_rows.assign(_eleito=self._is_elected(candidate_rows[col_status]))
                .groupby("_year", as_index=False)
                .agg(elected=("_eleito", "max"))
            )
            mandates = int(elected_per_year["elected"].sum())

        latest_status = None
        if col_status and not official_rows.empty:
            status_vals = self._normalize_text(official_rows[col_status]).replace("", pd.NA).dropna()
            latest_status = str(status_vals.iloc[0]) if not status_vals.empty else None

        identity_payload = self._candidate_identity_payload(candidate_rows)

        return {
            "candidate_id": str(candidate_id),
            "source_id": identity_payload["source_id"],
            "nr_cpf_candidato": identity_payload["nr_cpf_candidato"],
            "canonical_candidate_id": identity_payload["canonical_candidate_id"],
            "person_id": identity_payload["person_id"],
            "name": str(self._normalize_text(candidate_rows[col_name]).replace("", pd.NA).dropna().iloc[0]) if col_name else "",
            "number": (
                str(self._normalize_text(candidate_rows[col_number]).replace("", pd.NA).dropna().iloc[0])
                if col_number and self._normalize_text(candidate_rows[col_number]).replace("", pd.NA).dropna().any()
                else None
            ),
            "party": (
                str(self._normalize_text(candidate_rows[col_party]).replace("", pd.NA).dropna().iloc[0])
                if col_party and self._normalize_text(candidate_rows[col_party]).replace("", pd.NA).dropna().any()
                else None
            ),
            "coalition": (
                str(self._normalize_text(candidate_rows[col_coalition]).replace("", pd.NA).dropna().iloc[0])
                if col_coalition and self._normalize_text(candidate_rows[col_coalition]).replace("", pd.NA).dropna().any()
                else None
            ),
            "office": latest_office,
            "state": latest_state,
            "mandates": mandates,
            "status": latest_status,
            "turno_referencia": turno_referencia,
            "latest_vote_round": turno_referencia,
            "latest_vote_value": latest_votes,
            "votos_primeiro_turno": turn_breakdown["votos_primeiro_turno"],
            "votos_segundo_turno": turn_breakdown["votos_segundo_turno"],
            "votos_consolidados": consolidated_votes,
            "latest_election": {
                "year": latest_year,
                "turno_referencia": turno_referencia,
                "votes": latest_votes,
                "vote_share": vote_share,
                "state_rank": rank,
            },
            "foto_url": self._candidate_photo_url(latest_rows, latest_year)
            or self._same_person_photo_fallback(
                candidate_id=candidate_id,
                reference_rows=candidate_rows,
                year=year,
                state=state,
                office=office,
                municipio=municipio,
                live_photo_url=live_photo_url,
            ),
        }

    def candidate_vote_history(
        self,
        candidate_id: str,
        candidate_cpf: str | None = None,
        state: str | None = None,
        office: str | None = None,
        year: int | None = None,
        municipio: str | None = None,
    ) -> dict:
        return CandidateHistoryMixin.candidate_vote_history(
            self, candidate_id, candidate_cpf=candidate_cpf, state=state, office=office, year=year, municipio=municipio
        )

    def candidate_electorate_profile(
        self,
        candidate_id: str,
        year: int | None = None,
        state: str | None = None,
        office: str | None = None,
        municipality: str | None = None,
    ) -> dict:
        scoped = self._apply_filters(ano=year, uf=state, cargo=office, municipio=municipality)
        candidate_rows = scoped[self._candidate_mask(scoped, candidate_id)].copy()
        if candidate_rows.empty:
            return {
                "candidate_id": str(candidate_id),
                "source_id": None,
                "canonical_candidate_id": None,
                "person_id": None,
                **empty_electorate_profile(),
            }

        col_votes = next((c for c in ["QT_VOTOS_NOMINAIS_VALIDOS", "NR_VOTACAO_NOMINAL", "QT_VOTOS_NOMINAIS"] if c in candidate_rows.columns), None)
        profile = compute_electorate_profile(candidate_rows, self.electorate_profile_df, year, col_votes)

        identity_payload = self._candidate_identity_payload(candidate_rows)

        return {
            "candidate_id": str(candidate_id),
            "source_id": identity_payload["source_id"],
            "canonical_candidate_id": identity_payload["canonical_candidate_id"],
            "person_id": identity_payload["person_id"],
            **profile,
        }

    @staticmethod
    def _zone_text_series(series: pd.Series) -> pd.Series:
        return (
            series.fillna("")
            .astype(str)
            .str.strip()
            .str.replace(r"\.0$", "", regex=True)
            .replace({"": pd.NA, "nan": pd.NA, "NaN": pd.NA, "<NA>": pd.NA})
        )

    def _zone_votes_from_table(
        self,
        *,
        candidate_id: str,
        candidate_rows: pd.DataFrame,
        year: int | None,
        state: str | None,
        office: str | None,
        round_filter: int | None,
        municipality: str | None,
    ) -> pd.DataFrame:
        """Consulta votos por zona em candidate_zone_votes.parquet para cargos compactados no analytics."""
        empty = pd.DataFrame(columns=["_zona", "_municipio", "_uf", "_cd_municipio", "votes"])
        df = self.candidate_zone_votes_df
        if df is None or df.empty:
            return empty

        mask = df["nr_zona"].notna() & self._zone_text_series(df["nr_zona"]).notna()
        if year is not None:
            mask = mask & (pd.to_numeric(df["ano"], errors="coerce") == int(year)).fillna(False)
        elif "ANO_ELEICAO" in candidate_rows.columns and not candidate_rows.empty:
            years = {int(v) for v in pd.to_numeric(candidate_rows["ANO_ELEICAO"], errors="coerce").dropna().tolist()}
            if years:
                mask = mask & pd.to_numeric(df["ano"], errors="coerce").isin(years).fillna(False)

        if round_filter is not None:
            mask = mask & (pd.to_numeric(df["turno"], errors="coerce") == int(round_filter)).fillna(False)

        normalized_uf = self._normalize_uf_filter(state)
        df_uf = df["uf"].fillna("").astype(str).str.strip().str.upper()
        if normalized_uf:
            mask = mask & (df_uf == normalized_uf)
        elif "SG_UF" in candidate_rows.columns and not candidate_rows.empty:
            ufs = {str(v).strip().upper() for v in candidate_rows["SG_UF"].dropna() if str(v).strip()}
            if ufs:
                mask = mask & df_uf.isin(ufs)

        col_cargo = self._pick_col(["DS_CARGO", "DS_CARGO_D"])
        df_cargo = df["ds_cargo"].fillna("").astype(str).str.strip().str.lower()
        if office:
            mask = mask & (df_cargo == office.strip().lower())
        elif col_cargo and col_cargo in candidate_rows.columns and not candidate_rows.empty:
            cargos = {str(v).strip().lower() for v in candidate_rows[col_cargo].dropna() if str(v).strip()}
            if cargos:
                mask = mask & df_cargo.isin(cargos)

        if municipality:
            mun_norm = self._normalize_municipio_filter(municipality)
            if mun_norm:
                df_mun = df["nm_municipio"].fillna("").astype(str).map(self._normalize_municipio_filter)
                mask = mask & (df_mun == mun_norm)

        scoped = df[mask]
        if scoped.empty:
            return empty

        sqs: set[str] = set()
        if "SQ_CANDIDATO" in candidate_rows.columns and not candidate_rows.empty:
            for val in candidate_rows["SQ_CANDIDATO"].dropna().tolist():
                text = re.sub(r"\.0$", "", str(val).strip())
                if text and text.lower() != "nan":
                    sqs.add(text)

        if sqs:
            if all(s.lstrip("-").isdigit() for s in sqs):
                sq_nums = {int(s) for s in sqs}
                cand_mask = pd.to_numeric(scoped["sq_candidato"], errors="coerce").isin(sq_nums).fillna(False)
            else:
                cand_mask = self._zone_text_series(scoped["sq_candidato"]).isin(sqs).fillna(False)
            matched = scoped[cand_mask]
        else:
            cand_norm = str(candidate_id or "").strip()
            if not cand_norm:
                return empty
            cand_upper = self._normalize_value(cand_norm, uppercase=True)
            matched = pd.DataFrame()
            for col_name, target in (
                ("sq_candidato", cand_norm),
                ("nr_candidato", cand_norm),
                ("nm_urna_candidato", cand_upper),
            ):
                if col_name not in scoped.columns:
                    continue
                if col_name == "nm_urna_candidato":
                    col_mask = (
                        scoped[col_name]
                        .fillna("")
                        .astype(str)
                        .map(lambda value: self._normalize_value(value, uppercase=True))
                        == target
                    )
                else:
                    col_mask = self._zone_text_series(scoped[col_name]).fillna("") == target
                if col_mask.any():
                    matched = scoped[col_mask]
                    break

        if matched.empty:
            return empty

        prepared = pd.DataFrame(
            {
                "_zona": self._zone_text_series(matched["nr_zona"]),
                "_municipio": matched["nm_municipio"].fillna("").astype(str).str.strip().replace("", pd.NA),
                "_uf": matched["uf"].fillna("").astype(str).str.strip().str.upper().replace("", pd.NA),
                "_cd_municipio": self._zone_text_series(matched["cd_municipio"]),
                "_votes": pd.to_numeric(matched["votos"], errors="coerce").fillna(0.0),
            }
        ).dropna(subset=["_zona"])
        if prepared.empty:
            return empty
        return (
            prepared.groupby(["_zona", "_municipio", "_uf", "_cd_municipio"], as_index=False, dropna=False)
            .agg(votes=("_votes", "sum"))
            .sort_values("votes", ascending=False)
        )

    def candidate_vote_distribution(
        self,
        candidate_id: str,
        level: str,
        year: int | None = None,
        state: str | None = None,
        office: str | None = None,
        round_filter: int | None = None,
        municipality: str | None = None,
        sort_by: str | None = None,
        sort_order: str | None = None,
        page: int | None = None,
        page_size: int | None = None,
        trace_id: str | None = None,
    ) -> dict:
        level_key = (level or "").strip().lower()
        if level_key not in {"macroregiao", "uf", "municipio", "zona"}:
            return {"candidate_id": str(candidate_id), "level": level_key, "items": []}

        normalized_state = (state or "").strip().upper() or None
        if normalized_state in {"BR", "BRASIL"}:
            normalized_state = None
        normalized_municipio = self._normalize_municipio_filter(municipality) if municipality else None
        scoped = self._apply_filters(
            ano=year,
            turno=round_filter,
            uf=normalized_state,
            cargo=office,
            municipio=normalized_municipio,
        )
        candidate_rows = scoped[self._candidate_mask(scoped, candidate_id)].copy()
        lookup_rows = candidate_rows
        if lookup_rows.empty and level_key == "zona" and self.candidate_zone_votes_df is not None:
            unfiltered_mun = (
                self._apply_filters(
                    ano=year,
                    turno=round_filter,
                    uf=normalized_state,
                    cargo=office,
                    municipio=None,
                )
                if normalized_municipio
                else scoped
            )
            lookup_rows = unfiltered_mun[self._candidate_mask(unfiltered_mun, candidate_id)].copy()
            if lookup_rows.empty:
                cand_upper = self._normalize_value(candidate_id, uppercase=True)
                for col_name in ("NM_CANDIDATO", "NM_URNA_CANDIDATO"):
                    if col_name in unfiltered_mun.columns:
                        name_mask = (
                            unfiltered_mun[col_name]
                            .fillna("")
                            .astype(str)
                            .map(lambda value: self._normalize_value(value, uppercase=True))
                            == cand_upper
                        )
                        if name_mask.any():
                            lookup_rows = unfiltered_mun[name_mask].copy()
                            break

        col_votes = self._pick_col(["QT_VOTOS_NOMINAIS_VALIDOS", "NR_VOTACAO_NOMINAL", "QT_VOTOS_NOMINAIS"])
        if (lookup_rows.empty or not col_votes) and not (level_key == "zona" and self.candidate_zone_votes_df is not None):
            return {
                "candidate_id": str(candidate_id),
                "level": level_key,
                "page": page,
                "page_size": page_size,
                "total_items": 0,
                "items": [],
            }

        col_uf = self._pick_col(["SG_UF"])
        col_municipio = self._pick_col(["NM_UE", "NM_MUNICIPIO"])
        col_zona = self._pick_col(["NR_ZONA", "CD_ZONA", "SQ_ZONA"])
        col_cargo = self._pick_col(["DS_CARGO", "DS_CARGO_D"])
        col_cd_municipio = self._pick_col(["CD_MUNICIPIO"])
        if office:
            municipal_scope = self._cargo_scope(office) == "municipio"
        elif col_cargo and not lookup_rows.empty:
            cargo_norm = self._normalize_text(lookup_rows[col_cargo]).apply(self._normalize_ascii_upper)
            municipal_scope = cargo_norm.isin(MUNICIPAL_CARGOS).any()
        else:
            municipal_scope = False

        if level_key == "macroregiao":
            if not col_uf:
                return {"candidate_id": str(candidate_id), "level": level_key, "items": []}
            grouped = candidate_rows.assign(
                key=self._normalize_text(candidate_rows[col_uf]).str.upper().map(UF_TO_MACROREGIAO).fillna("N/A"),
                label=self._normalize_text(candidate_rows[col_uf]).str.upper().map(UF_TO_MACROREGIAO).fillna("N/A"),
                _votes=pd.to_numeric(candidate_rows[col_votes], errors="coerce").fillna(0),
            )
        elif level_key == "uf":
            if not col_uf:
                return {"candidate_id": str(candidate_id), "level": level_key, "items": []}
            grouped = candidate_rows.assign(
                key=self._normalize_text(candidate_rows[col_uf]).str.upper().replace("", "N/A"),
                label=self._normalize_text(candidate_rows[col_uf]).str.upper().replace("", "N/A"),
                _votes=pd.to_numeric(candidate_rows[col_votes], errors="coerce").fillna(0),
            )
        elif level_key == "municipio":
            if not col_municipio:
                return {"candidate_id": str(candidate_id), "level": level_key, "items": []}
            scoped_votes = scoped.assign(_votes=pd.to_numeric(scoped[col_votes], errors="coerce").fillna(0))
            candidate_votes = candidate_rows.assign(_votes=pd.to_numeric(candidate_rows[col_votes], errors="coerce").fillna(0))
            city_totals = (
                scoped_votes.assign(_municipio=self._normalize_text(scoped_votes[col_municipio]).replace("", pd.NA))
                .dropna(subset=["_municipio"])
                .groupby("_municipio", as_index=False)
                .agg(votos_validos_do_municipio=("_votes", "sum"))
            )
            grouped = (
                candidate_votes.assign(_municipio=self._normalize_text(candidate_votes[col_municipio]).replace("", pd.NA))
                .dropna(subset=["_municipio"])
                .groupby("_municipio", as_index=False)
                .agg(qt_votos=("_votes", "sum"))
                .merge(city_totals, on="_municipio", how="left")
            )
            total_candidate_votes = float(grouped["qt_votos"].sum())
            grouped = grouped.assign(
                key=grouped["_municipio"].astype(str),
                label=grouped["_municipio"].astype(str),
                votes=grouped["qt_votos"].astype(float),
                vote_share=grouped["qt_votos"].apply(lambda value: _safe_percent(float(value), total_candidate_votes)),
                nm_municipio=grouped["_municipio"].astype(str),
                votos_validos_do_municipio=grouped["votos_validos_do_municipio"].fillna(0).astype(float),
                percentual_candidato_no_municipio=grouped.apply(
                    lambda row: _safe_percent(float(row["qt_votos"]), float(row["votos_validos_do_municipio"] or 0)),
                    axis=1,
                ),
                percentual_no_total_do_candidato=grouped["qt_votos"].apply(
                    lambda value: _safe_percent(float(value), total_candidate_votes)
                ),
            )
            grouped = grouped.assign(
                categoria_impacto=grouped["percentual_no_total_do_candidato"].apply(_impact_category)
            )
            items = [
                {
                    "key": str(row["key"]),
                    "label": str(row["label"]),
                    "votes": int(row["votes"]),
                    "vote_share": round(float(row["vote_share"]), 4),
                    "nm_municipio": str(row["nm_municipio"]),
                    "votos_validos_do_municipio": int(float(row["votos_validos_do_municipio"] or 0)),
                    "qt_votos": int(float(row["qt_votos"])),
                    "percentual_candidato_no_municipio": float(row["percentual_candidato_no_municipio"]),
                    "percentual_no_total_do_candidato": float(row["percentual_no_total_do_candidato"]),
                    "categoria_impacto": str(row["categoria_impacto"]),
                }
                for _, row in grouped.iterrows()
            ]
            sort_map = {
                "key": lambda item: item["key"],
                "label": lambda item: item["label"],
                "votes": lambda item: item["votes"],
                "vote_share": lambda item: item["vote_share"],
                "nm_municipio": lambda item: item["nm_municipio"],
                "votos_validos_do_municipio": lambda item: item["votos_validos_do_municipio"],
                "qt_votos": lambda item: item["qt_votos"],
                "percentual_candidato_no_municipio": lambda item: item["percentual_candidato_no_municipio"],
                "percentual_no_total_do_candidato": lambda item: item["percentual_no_total_do_candidato"],
                "categoria_impacto": lambda item: item["categoria_impacto"],
            }
            effective_sort_by = (sort_by or "qt_votos").strip().lower()
            if effective_sort_by not in sort_map:
                effective_sort_by = "qt_votos"
            effective_sort_order = (sort_order or "desc").strip().lower()
            reverse = effective_sort_order != "asc"
            items = sorted(items, key=sort_map[effective_sort_by], reverse=reverse)
            total_items = len(items)
            if page is not None and page_size is not None:
                offset = (int(page) - 1) * int(page_size)
                items = items[offset : offset + int(page_size)]
            return {
                "candidate_id": str(candidate_id),
                "level": level_key,
                "page": page,
                "page_size": page_size,
                "total_items": total_items,
                "items": items,
            }
        else:
            if not col_zona and self.candidate_zone_votes_df is None:
                return {"candidate_id": str(candidate_id), "level": level_key, "items": []}
            if col_zona and col_votes and not candidate_rows.empty:
                normalized_zone = self._zone_text_series(candidate_rows[col_zona])
                grouped = candidate_rows.assign(
                    _zona=normalized_zone,
                    _municipio=(
                        self._normalize_text(candidate_rows[col_municipio]).replace("", pd.NA)
                        if col_municipio
                        else pd.Series([pd.NA] * len(candidate_rows), index=candidate_rows.index)
                    ),
                    _uf=(
                        self._normalize_text(candidate_rows[col_uf]).str.upper().replace("", pd.NA)
                        if col_uf
                        else pd.Series([pd.NA] * len(candidate_rows), index=candidate_rows.index)
                    ),
                    _cd_municipio=(
                        self._zone_text_series(candidate_rows[col_cd_municipio])
                        if col_cd_municipio
                        else pd.Series([pd.NA] * len(candidate_rows), index=candidate_rows.index)
                    ),
                    _votes=pd.to_numeric(candidate_rows[col_votes], errors="coerce").fillna(0),
                ).dropna(subset=["_zona"])

                agg = (
                    grouped.groupby(["_zona", "_municipio", "_uf", "_cd_municipio"], as_index=False, dropna=False)
                    .agg(votes=("_votes", "sum"))
                    .sort_values("votes", ascending=False)
                )
            else:
                agg = pd.DataFrame(columns=["_zona", "_municipio", "_uf", "_cd_municipio", "votes"])

            if agg.empty and self.candidate_zone_votes_df is not None:
                agg = self._zone_votes_from_table(
                    candidate_id=candidate_id,
                    candidate_rows=lookup_rows,
                    year=year,
                    state=normalized_state,
                    office=office,
                    round_filter=round_filter,
                    municipality=municipality,
                )

            if agg.empty and lookup_rows.empty:
                return {
                    "candidate_id": str(candidate_id),
                    "level": level_key,
                    "page": page,
                    "page_size": page_size,
                    "total_items": 0,
                    "items": [],
                }
            if municipal_scope:
                self._log_municipal_zone_debug(
                    event="candidate_vote_distribution_municipal_zone_base",
                    trace_id=trace_id,
                    normalized_filters={
                        "candidate_id": str(candidate_id),
                        "ano": year,
                        "cargo": office,
                        "uf": normalized_state,
                        "municipio": normalized_municipio,
                        "turno": round_filter,
                        "level": "zona",
                    },
                    plan="pandas_groupby(candidate_rows by zona/municipio/uf after normalized filters)",
                    counts={
                        "rows_candidate": int(len(candidate_rows)),
                        "rows_grouped": int(len(agg)),
                        "total_candidate_votes": int(float(agg["votes"].sum())) if not agg.empty else 0,
                    },
                )
            total_candidate_votes = float(agg["votes"].sum()) if not agg.empty else 0.0
            total_votes_safe = total_candidate_votes if total_candidate_votes > 0 else 1.0
            items: list[dict[str, object]] = []
            for _, row in agg.iterrows():
                zone_id = str(row["_zona"])
                row_votes = float(pd.to_numeric(row["votes"], errors="coerce") or 0.0)
                vote_share = round((row_votes / total_votes_safe) * 100, 4)
                row_municipio = str(row["_municipio"]) if pd.notna(row["_municipio"]) else None
                row_uf = str(row["_uf"]) if pd.notna(row["_uf"]) else None
                row_cd = row["_cd_municipio"] if "_cd_municipio" in row.index and pd.notna(row["_cd_municipio"]) else None
                codes = lookup_municipio(row_uf, row_cd, row_municipio)
                if municipal_scope:
                    impact = _impact_category(vote_share)
                    items.append(
                        {
                            "key": f"zona-{zone_id}",
                            "label": f"Zona {zone_id}",
                            "votes": int(row_votes),
                            "vote_share": vote_share,
                            "impact_category": impact,
                            "candidate_total_share": vote_share,
                            "zone_id": zone_id,
                            "zone_name": f"Zona {zone_id}",
                            "municipio": row_municipio,
                            "uf": row_uf,
                            "cd_municipio": codes["cd_municipio"],
                            "cd_municipio_ibge": codes["cd_municipio_ibge"],
                            "categoria_impacto": impact,
                            "percentual_no_total_do_candidato": vote_share,
                        }
                    )
                else:
                    label = (
                        f"{str(row['_municipio'])} - Zona {zone_id}"
                        if pd.notna(row["_municipio"])
                        else f"Zona {zone_id}"
                    )
                    items.append(
                        {
                            "key": zone_id,
                            "label": label,
                            "votes": int(row_votes),
                            "vote_share": vote_share,
                            "zone_id": zone_id,
                            "zone_name": f"Zona {zone_id}",
                            "municipio": row_municipio,
                            "uf": row_uf,
                            "cd_municipio": codes["cd_municipio"],
                            "cd_municipio_ibge": codes["cd_municipio_ibge"],
                        }
                    )
            sort_map = {
                "key": lambda item: item["key"],
                "label": lambda item: item["label"],
                "votes": lambda item: item["votes"],
                "vote_share": lambda item: item["vote_share"],
                "impact_category": lambda item: str(item.get("impact_category", "")),
                "candidate_total_share": lambda item: float(item.get("candidate_total_share", 0.0)),
                "zone_id": lambda item: str(item.get("zone_id", "")),
                "zone_name": lambda item: str(item.get("zone_name", "")),
            }
            effective_sort_by = (sort_by or "votes").strip().lower()
            if effective_sort_by not in sort_map:
                effective_sort_by = "votes"
            effective_sort_order = (sort_order or "desc").strip().lower()
            reverse = effective_sort_order != "asc"
            items = sorted(items, key=sort_map[effective_sort_by], reverse=reverse)
            total_items = len(items)
            if page is not None and page_size is not None:
                offset = (int(page) - 1) * int(page_size)
                items = items[offset : offset + int(page_size)]
            return {
                "candidate_id": str(candidate_id),
                "level": level_key,
                "page": page,
                "page_size": page_size,
                "total_items": total_items,
                "total_candidate_votes": int(total_candidate_votes),
                "items": items,
            }

        agg = grouped.groupby(["key", "label"], as_index=False).agg(votes=("_votes", "sum")).sort_values("votes", ascending=False)
        total_votes = float(agg["votes"].sum()) or 1.0
        items = [
            {
                "key": str(row["key"]),
                "label": str(row["label"]),
                "votes": int(row["votes"]),
                "vote_share": round((float(row["votes"]) / total_votes) * 100, 4),
            }
            for _, row in agg.iterrows()
        ]
        if page is not None and page_size is not None:
            sort_map = {
                "key": lambda item: item["key"],
                "label": lambda item: item["label"],
                "votes": lambda item: item["votes"],
                "vote_share": lambda item: item["vote_share"],
            }
            effective_sort_by = (sort_by or "votes").strip().lower()
            if effective_sort_by not in sort_map:
                effective_sort_by = "votes"
            effective_sort_order = (sort_order or "desc").strip().lower()
            reverse = effective_sort_order != "asc"
            items = sorted(items, key=sort_map[effective_sort_by], reverse=reverse)
            total_items = len(items)
            offset = (int(page) - 1) * int(page_size)
            items = items[offset : offset + int(page_size)]
            return {
                "candidate_id": str(candidate_id),
                "level": level_key,
                "page": page,
                "page_size": page_size,
                "total_items": total_items,
                "items": items,
            }
        return {
            "candidate_id": str(candidate_id),
            "level": level_key,
            "total_items": len(items),
            "items": items,
        }

    def candidates_compare(
        self,
        candidate_ids: list[str],
        year: int | None = None,
        state: str | None = None,
        office: str | None = None,
        turno: int | None = None,
    ) -> dict:
        return CandidateHistoryMixin.candidates_compare(self, candidate_ids, year=year, state=state, office=office, turno=turno)

    def search_candidates(
        self,
        q: str,
        ano: int,
        turno: int | None = None,
        uf: str | None = None,
        cargo: str | None = None,
        partido: str | None = None,
        page: int = 1,
        page_size: int = 20,
    ) -> dict:
        return CandidateHistoryMixin.search_candidates(self, q, ano, turno=turno, uf=uf, cargo=cargo, partido=partido, page=page, page_size=page_size)

    def official_vacancies(
        self,
        group_by: str = "cargo",
        ano: int | None = None,
        turno: int | None = None,
        uf: str | None = None,
        cargo: str | None = None,
        municipio: str | None = None,
    ) -> dict:
        allowed_groups = {"cargo", "uf", "municipio"}
        if group_by not in allowed_groups:
            return {"group_by": group_by, "total_vagas_oficiais": 0, "items": []}

        col_ano = self._pick_col(["ANO_ELEICAO", "NR_ANO_ELEICAO"])
        col_uf = self._pick_col(["SG_UF"])
        col_cargo = self._pick_col(["DS_CARGO", "DS_CARGO_D"])
        col_municipio = self._pick_col(["NM_UE", "NM_MUNICIPIO"])
        col_candidato = self._pick_col(["SQ_CANDIDATO", "NR_CANDIDATO", "NM_CANDIDATO"])
        col_situacao = self._pick_col(["DS_SIT_TOT_TURNO"])
        col_qt_vagas = self._pick_col(["QT_VAGAS", "QTD_VAGAS", "QTDE_VAGAS"])

        if not col_candidato or not col_situacao:
            return {"group_by": group_by, "total_vagas_oficiais": 0, "items": []}

        if group_by == "cargo" and not col_cargo:
            return {"group_by": group_by, "total_vagas_oficiais": 0, "items": []}
        if group_by == "uf" and not col_uf:
            return {"group_by": group_by, "total_vagas_oficiais": 0, "items": []}
        if group_by == "municipio" and (not col_municipio or not col_cargo):
            return {"group_by": group_by, "total_vagas_oficiais": 0, "items": []}

        df = self._apply_filters(
            ano=ano,
            turno=turno,
            uf=uf,
            cargo=cargo,
            municipio=municipio,
            somente_eleitos=False,
        )
        if df.empty:
            return {"group_by": group_by, "total_vagas_oficiais": 0, "items": []}

        if group_by == "municipio":
            cargos_upper = self._normalize_text(df[col_cargo]).str.upper()
            df = df[cargos_upper.isin(MUNICIPAL_CARGOS)]
            if df.empty:
                return {"group_by": group_by, "total_vagas_oficiais": 0, "items": []}

        group_col_map = {"cargo": col_cargo, "uf": col_uf, "municipio": col_municipio}
        group_col = group_col_map[group_by]

        if col_qt_vagas:
            tmp = df.assign(
                _ano=(
                    pd.to_numeric(df[col_ano], errors="coerce").astype("Int64")
                    if col_ano
                    else pd.Series([pd.NA] * len(df), index=df.index)
                ),
                _uf=(
                    self._normalize_text(df[col_uf]).str.upper().replace("", "N/A")
                    if col_uf
                    else pd.Series(["N/A"] * len(df), index=df.index)
                ),
                _cargo=(
                    self._normalize_text(df[col_cargo]).replace("", "N/A")
                    if col_cargo
                    else pd.Series(["N/A"] * len(df), index=df.index)
                ),
                _municipio=(
                    self._normalize_text(df[col_municipio]).replace("", "N/A")
                    if col_municipio
                    else pd.Series(["N/A"] * len(df), index=df.index)
                ),
                _group=self._normalize_text(df[group_col]).replace("", "N/A"),
                _qt_vagas=pd.to_numeric(df[col_qt_vagas], errors="coerce").fillna(0),
            )
            tmp["_scope"] = tmp["_cargo"].apply(self._cargo_scope)
            tmp["_unit_key"] = (
                tmp["_ano"].astype(str) + "|" + tmp["_uf"] + "|" + tmp["_cargo"] + "|" + tmp["_municipio"]
            )
            mask_uf = tmp["_scope"] == "uf"
            if mask_uf.any():
                tmp.loc[mask_uf, "_unit_key"] = (
                    tmp.loc[mask_uf, "_ano"].astype(str)
                    + "|"
                    + tmp.loc[mask_uf, "_uf"]
                    + "|"
                    + tmp.loc[mask_uf, "_cargo"]
                )
            mask_nacional = tmp["_scope"] == "nacional"
            if mask_nacional.any():
                tmp.loc[mask_nacional, "_unit_key"] = (
                    tmp.loc[mask_nacional, "_ano"].astype(str)
                    + "|"
                    + tmp.loc[mask_nacional, "_cargo"]
                )
            # QT_VAGAS so existe onde o TSE publicou consulta_vagas; nas demais disputas vale o numero
            # de eleitos distintos (e 1 nos cargos de vaga unica, mesmo sem eleito registrado).
            unit_keys = self._candidate_unit_keys(df)
            tmp = tmp.assign(
                _person=unit_keys.where(self._is_elected(df[col_situacao])),
            )
            unit = (
                tmp.groupby("_unit_key", as_index=False)
                .agg(
                    vagas_oficiais=("_qt_vagas", "max"),
                    eleitos=("_person", "nunique"),
                    ano=("_ano", "max"),
                    uf=("_uf", "max"),
                    cargo=("_cargo", "max"),
                    municipio=("_municipio", "max"),
                    group_value=("_group", "max"),
                    scope=("_scope", "max"),
                )
                .copy()
            )
            single_seat = unit["cargo"].astype(str).str.upper().isin(SINGLE_SEAT_CARGOS)
            fallback = unit["eleitos"].where(~single_seat, unit["eleitos"].clip(lower=1))
            unit = unit.assign(vagas_oficiais=unit["vagas_oficiais"].where(unit["vagas_oficiais"] > 0, fallback))
            if group_by == "municipio":
                unit = unit[unit["scope"] == "municipio"]
            grouped = (
                unit.groupby("group_value", as_index=False)
                .agg(vagas_oficiais=("vagas_oficiais", "sum"))
                .sort_values("vagas_oficiais", ascending=False)
            )
        else:
            elected = df[self._is_elected(df[col_situacao])].copy()
            if elected.empty:
                return {"group_by": group_by, "total_vagas_oficiais": 0, "items": []}
            dedup_keys = [group_col, col_candidato]
            if col_ano:
                dedup_keys.append(col_ano)
            if col_cargo:
                dedup_keys.append(col_cargo)
            if group_by == "municipio" and col_municipio:
                dedup_keys.append(col_municipio)
            dedup = elected.drop_duplicates(subset=dedup_keys, keep="first").copy()
            grouped = (
                dedup.assign(_group=self._normalize_text(dedup[group_col]).replace("", "N/A"))
                .groupby("_group", dropna=False)
                .agg(vagas_oficiais=("_group", "size"))
                .reset_index()
                .sort_values("vagas_oficiais", ascending=False)
            )

        items: list[dict] = []
        for _, row in grouped.iterrows():
            group_col_name = "group_value" if "group_value" in grouped.columns else "_group"
            group_val = str(row[group_col_name]) if pd.notna(row[group_col_name]) else "N/A"
            items.append(
                {
                    "ano": int(ano) if ano is not None else None,
                    "uf": (group_val if group_by == "uf" else (uf.upper().strip() if uf else None)),
                    "cargo": (group_val if group_by == "cargo" else (cargo.strip() if cargo else None)),
                    "municipio": (
                        group_val if group_by == "municipio" else (municipio.strip() if municipio else None)
                    ),
                    "vagas_oficiais": int(row["vagas_oficiais"]),
                }
            )

        return {
            "group_by": group_by,
            "total_vagas_oficiais": int(sum(item["vagas_oficiais"] for item in items)),
            "items": items,
        }
