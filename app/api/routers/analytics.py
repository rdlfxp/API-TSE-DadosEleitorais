from fastapi import APIRouter, HTTPException, Query, Request, Response

from app.api.dependencies import (
    MEMORY_CACHE_TTL_BY_ENDPOINT,
    get_service,
    is_broad_top_candidates_scope,
    is_unscoped_candidate_search,
    mark_legacy_candidate_search,
    normalize_search_cache_key,
    resolve_year_param,
    run_analytics_query,
)
from app.api.errors import ERROR_RESPONSES
from app.core.config import settings
from app.domain.municipios import list_municipios
from app.services.analytics.municipal_results import MUNICIPAL_RESULT_CARGOS, UF_RESULT_CARGOS, normalize_cargo
from app.schemas import (
    AgeStatsResponse,
    CandidateSearchResponse,
    CorRacaComparativoResponse,
    FilterOptionsResponse,
    GroupedDistributionResponse,
    MunicipalResultsResponse,
    UFResultsResponse,
    MunicipiosResponse,
    OccupationGenderResponse,
    OfficialVacanciesResponse,
    OverviewResponse,
    PolarizacaoResponse,
    RankingResponse,
    TimeSeriesResponse,
    TopCandidatesResponse,
    UFMapResponse,
)


router = APIRouter()


@router.get("/v1/analytics/municipios", response_model=MunicipiosResponse, responses=ERROR_RESPONSES)
def analytics_municipios(request: Request, uf: str = Query(..., min_length=2, max_length=2, description="UF (ex.: SP)."), ano: int | None = Query(default=None, description="Ano municipal para `segundo_turno` (padrao: o mais recente com Prefeito na UF)."), year: int | None = Query(default=None)) -> MunicipiosResponse:
    resolved_ano = resolve_year_param(ano=ano, year=year)
    uf_key = uf.strip().upper()

    def build() -> dict[str, object]:
        resolved_year, second_round = get_service().mayor_second_round(uf_key, resolved_ano)
        items = [
            {
                "nome": row["nome"],
                "cd_municipio": row["cd_tse"],
                "cd_municipio_ibge": row["cd_ibge"],
                "segundo_turno": (row["cd_tse"] in second_round) if second_round is not None else None,
            }
            for row in list_municipios(uf_key)
        ]
        return {"uf": uf_key, "ano": resolved_year, "total": len(items), "items": items}

    data = run_analytics_query(request, "/v1/analytics/municipios", {"uf": uf_key, "ano": resolved_ano}, build, cache_ttl_seconds=MEMORY_CACHE_TTL_BY_ENDPOINT["/v1/analytics/municipios"])
    return MunicipiosResponse(**data)


@router.get("/v1/analytics/resultado-municipios", response_model=MunicipalResultsResponse, responses=ERROR_RESPONSES)
def analytics_municipal_results(request: Request, uf: str = Query(..., min_length=2, max_length=2, description="UF (ex.: SP)."), cargo: str = Query(..., description="Presidente, Governador, Senador, Deputado Federal, Deputado Estadual, Deputado Distrital, Prefeito ou Vereador."), ano: int | None = Query(default=None), year: int | None = Query(default=None), turno: int | None = Query(default=None, ge=1, le=2, description="Sem turno, cada municipio usa o ultimo turno com votos (nao soma 1o e 2o)."), top_n: int = Query(default=3, ge=1, le=10, description="Quantos candidatos devolver por municipio.")) -> MunicipalResultsResponse:
    """Quem liderou a votacao do cargo em cada municipio da UF (base do mapa coropletico).

    O lider e o mais votado no municipio, tambem em cargos proporcionais e no Presidente/Governador (nao e o eleito da disputa).
    Governador, Senador e Deputados so tem detalhe municipal de 2018 em diante.
    """
    resolved_ano = resolve_year_param(ano=ano, year=year)
    if resolved_ano is None:
        raise HTTPException(status_code=400, detail="Parametro obrigatorio ausente: ano (ou year).")
    cargo_key = normalize_cargo(cargo)
    if cargo_key not in MUNICIPAL_RESULT_CARGOS:
        raise HTTPException(status_code=400, detail="cargo invalido para resultado por municipio. Use: " + ", ".join(sorted(c.title() for c in MUNICIPAL_RESULT_CARGOS)) + ".")
    uf_key = uf.strip().upper()

    def build() -> dict[str, object]:
        data = get_service().municipal_results(ano=resolved_ano, cargo=cargo_key, uf=uf_key, turno=turno, top_n=top_n)
        if data["total"] == 0:
            # Levantado aqui dentro para que o "sem dados" nao fique em cache.
            raise HTTPException(status_code=404, detail=f"Sem resultado por municipio para {cargo_key.title()} em {uf_key}, {resolved_ano}" + (f", turno {turno}." if turno else "."))
        return data

    data = run_analytics_query(request, "/v1/analytics/resultado-municipios", {"ano": resolved_ano, "cargo": cargo_key, "uf": uf_key, "turno": turno, "top_n": top_n}, build, cache_ttl_seconds=MEMORY_CACHE_TTL_BY_ENDPOINT["/v1/analytics/resultado-municipios"])
    return MunicipalResultsResponse(**data)


@router.get("/v1/analytics/resultado-ufs", response_model=UFResultsResponse, responses=ERROR_RESPONSES)
def analytics_uf_results(request: Request, cargo: str = Query(..., description="Presidente, Governador ou Senador."), ano: int | None = Query(default=None), year: int | None = Query(default=None), turno: int | None = Query(default=None, ge=1, le=2, description="Sem turno, cada UF usa o ultimo turno com votos (nao soma 1o e 2o)."), top_n: int = Query(default=3, ge=1, le=10, description="Quantos candidatos devolver por UF.")) -> UFResultsResponse:
    """Quem liderou a votacao do cargo em cada UF (nivel Brasil do mapa coropletico).

    So para disputas estaduais/nacionais (Presidente, Governador, Senador); o lider e o mais votado na UF.
    """
    resolved_ano = resolve_year_param(ano=ano, year=year)
    if resolved_ano is None:
        raise HTTPException(status_code=400, detail="Parametro obrigatorio ausente: ano (ou year).")
    cargo_key = normalize_cargo(cargo)
    if cargo_key not in UF_RESULT_CARGOS:
        raise HTTPException(status_code=400, detail="cargo invalido para resultado por UF. Use: " + ", ".join(sorted(c.title() for c in UF_RESULT_CARGOS)))

    def build() -> dict[str, object]:
        data = get_service().uf_results(ano=resolved_ano, cargo=cargo_key, turno=turno, top_n=top_n)
        if data["total"] == 0:
            raise HTTPException(status_code=404, detail=f"Sem resultado por UF para {cargo_key.title()}, {resolved_ano}" + (f", turno {turno}" if turno else "") + ".")
        return data

    data = run_analytics_query(request, "/v1/analytics/resultado-ufs", {"ano": resolved_ano, "cargo": cargo_key, "turno": turno, "top_n": top_n}, build, cache_ttl_seconds=MEMORY_CACHE_TTL_BY_ENDPOINT["/v1/analytics/resultado-ufs"])
    return UFResultsResponse(**data)


@router.get("/v1/analytics/overview", response_model=OverviewResponse, responses=ERROR_RESPONSES)
def analytics_overview(request: Request, ano: int | None = None, year: int | None = None, turno: int | None = Query(default=None, ge=1, le=2), uf: str | None = Query(default=None, min_length=2, max_length=2), cargo: str | None = None, municipio: str | None = None) -> OverviewResponse:
    resolved_ano = resolve_year_param(ano=ano, year=year)
    filters = {"ano": resolved_ano, "turno": turno, "uf": uf, "cargo": cargo, "municipio": municipio}
    data = run_analytics_query(request, "/v1/analytics/overview", filters, lambda: get_service().overview(ano=resolved_ano, turno=turno, uf=uf, cargo=cargo, municipio=municipio), cache_ttl_seconds=MEMORY_CACHE_TTL_BY_ENDPOINT["/v1/analytics/overview"])
    return OverviewResponse(**data)


@router.get("/v1/analytics/filtros", response_model=FilterOptionsResponse, responses=ERROR_RESPONSES)
def analytics_filter_options(request: Request) -> FilterOptionsResponse:
    data = run_analytics_query(request, "/v1/analytics/filtros", {}, lambda: get_service().filter_options(), cache_ttl_seconds=MEMORY_CACHE_TTL_BY_ENDPOINT["/v1/analytics/filtros"])
    return FilterOptionsResponse(**data)


@router.get("/v1/analytics/top-candidatos", response_model=TopCandidatesResponse, responses=ERROR_RESPONSES)
def analytics_top_candidates(request: Request, ano: int | None = None, year: int | None = None, turno: int | None = Query(default=None, ge=1, le=2), uf: str | None = Query(default=None, min_length=2, max_length=2), cargo: str | None = None, partido: str | None = None, municipio: str | None = None, top_n: int | None = Query(default=None, ge=1, le=settings.max_top_n), page: int = Query(default=1, ge=1), page_size: int | None = Query(default=None, ge=1, le=settings.max_top_n), somente_eleitos: bool = Query(default=False, description="Quando true, devolve apenas candidatos eleitos (no ultimo turno do cargo, se turno nao for informado).")) -> TopCandidatesResponse:
    resolved_ano = resolve_year_param(ano=ano, year=year)
    requested_page_size = min(page_size or top_n or settings.default_top_n, settings.max_top_n)
    effective_page_size = requested_page_size
    if is_broad_top_candidates_scope(uf=uf, cargo=cargo, partido=partido, municipio=municipio):
        effective_page_size = min(requested_page_size, max(1, int(settings.analytics_broad_query_max_page_size)))
    filters = {"ano": resolved_ano, "turno": turno, "uf": uf, "cargo": cargo, "partido": partido, "municipio": municipio, "top_n": top_n, "page": page, "page_size": page_size, "effective_page_size": effective_page_size, "somente_eleitos": somente_eleitos}
    def fallback_payload() -> dict[str, object]:
        return {"top_n": effective_page_size, "page": page, "page_size": effective_page_size, "total": 0, "total_pages": 0, "items": []}

    data = run_analytics_query(request, "/v1/analytics/top-candidatos", filters, lambda: get_service().top_candidates(ano=resolved_ano, turno=turno, uf=uf, cargo=cargo, partido=partido, municipio=municipio, top_n=effective_page_size, page=page, page_size=effective_page_size, somente_eleitos=somente_eleitos), cache_ttl_seconds=MEMORY_CACHE_TTL_BY_ENDPOINT["/v1/analytics/top-candidatos"], fallback_factory=fallback_payload)
    return TopCandidatesResponse(**data)


@router.get("/v1/analytics/candidatos/search", response_model=CandidateSearchResponse, responses=ERROR_RESPONSES)
def analytics_candidates_text_search(request: Request, q: str = Query(..., min_length=2, description="Busca textual por nome do candidato"), ano: int | None = Query(default=None), year: int | None = Query(default=None), turno: int | None = Query(default=None, ge=1, le=2), uf: str | None = Query(default=None, min_length=2, max_length=2), cargo: str | None = None, partido: str | None = None, page: int = Query(default=1, ge=1), page_size: int = Query(default=20, ge=1, le=100)) -> CandidateSearchResponse:
    resolved_ano = resolve_year_param(ano=ano, year=year)
    if resolved_ano is None:
        raise HTTPException(status_code=400, detail="Parametro obrigatorio ausente: ano (ou year).")
    if is_unscoped_candidate_search(q, uf=uf, cargo=cargo, partido=partido):
        return CandidateSearchResponse(page=page, page_size=page_size, total=0, total_pages=0, items=[])
    filters = {"q": normalize_search_cache_key(q), "ano": resolved_ano, "turno": turno, "uf": uf, "cargo": cargo, "partido": partido, "page": page, "page_size": page_size}
    data = run_analytics_query(request, "/v1/analytics/candidatos/search", filters, lambda: get_service().search_candidates(q=q, ano=resolved_ano, turno=turno, uf=uf, cargo=cargo, partido=partido, page=page, page_size=page_size), cache_ttl_seconds=settings.analytics_search_cache_ttl_seconds)
    return CandidateSearchResponse(**data)


@router.get("/v1/analytics/candidatos", response_model=CandidateSearchResponse, responses=ERROR_RESPONSES, deprecated=True)
def analytics_candidates_search_legacy(request: Request, response: Response, query: str = Query(..., min_length=2, description="Parametro legado. Use q em /v1/analytics/candidatos/search"), ano: int | None = Query(default=None), year: int | None = Query(default=None), turno: int | None = Query(default=None, ge=1, le=2), uf: str | None = Query(default=None, min_length=2, max_length=2), cargo: str | None = None, partido: str | None = None, page: int = Query(default=1, ge=1), page_size: int = Query(default=20, ge=1, le=100)) -> CandidateSearchResponse:
    mark_legacy_candidate_search(response)
    resolved_ano = resolve_year_param(ano=ano, year=year)
    if resolved_ano is None:
        raise HTTPException(status_code=400, detail="Parametro obrigatorio ausente: ano (ou year).")
    if is_unscoped_candidate_search(query, uf=uf, cargo=cargo, partido=partido):
        return CandidateSearchResponse(page=page, page_size=page_size, total=0, total_pages=0, items=[])
    filters = {"query": normalize_search_cache_key(query), "ano": resolved_ano, "turno": turno, "uf": uf, "cargo": cargo, "partido": partido, "page": page, "page_size": page_size}
    data = run_analytics_query(request, "/v1/analytics/candidatos", filters, lambda: get_service().search_candidates(q=query, ano=resolved_ano, turno=turno, uf=uf, cargo=cargo, partido=partido, page=page, page_size=page_size), cache_ttl_seconds=settings.analytics_search_cache_ttl_seconds)
    return CandidateSearchResponse(**data)


@router.get("/v1/analytics/distribuicao", response_model=GroupedDistributionResponse, responses=ERROR_RESPONSES)
def analytics_distribution(request: Request, group_by: str = Query(..., description="Valores: status, genero, instrucao, cor_raca, estado_civil, ocupacao, cargo, uf, partido"), ano: int | None = None, year: int | None = None, turno: int | None = Query(default=None, ge=1, le=2), uf: str | None = Query(default=None, min_length=2, max_length=2), cargo: str | None = None, municipio: str | None = None, somente_eleitos: bool = False) -> GroupedDistributionResponse:
    resolved_ano = resolve_year_param(ano=ano, year=year)
    allowed_group_by = {"status", "genero", "instrucao", "cor_raca", "estado_civil", "ocupacao", "cargo", "uf", "partido"}
    if group_by not in allowed_group_by:
        raise HTTPException(status_code=400, detail="group_by invalido ou coluna ausente no dataset")
    filters = {"group_by": group_by, "ano": resolved_ano, "turno": turno, "uf": uf, "cargo": cargo, "municipio": municipio, "somente_eleitos": somente_eleitos}
    items = run_analytics_query(request, "/v1/analytics/distribuicao", filters, lambda: get_service().distribution(group_by=group_by, ano=resolved_ano, turno=turno, uf=uf, cargo=cargo, municipio=municipio, somente_eleitos=somente_eleitos), cache_ttl_seconds=MEMORY_CACHE_TTL_BY_ENDPOINT["/v1/analytics/distribuicao"])
    return GroupedDistributionResponse(group_by=group_by, items=items)


@router.get("/v1/analytics/cor-raca-comparativo", response_model=CorRacaComparativoResponse, responses=ERROR_RESPONSES)
def analytics_cor_raca_comparativo(request: Request, ano: int | None = None, year: int | None = None, turno: int | None = Query(default=None, ge=1, le=2), uf: str | None = Query(default=None, min_length=2, max_length=2), cargo: str | None = None, municipio: str | None = None) -> CorRacaComparativoResponse:
    resolved_ano = resolve_year_param(ano=ano, year=year)
    filters = {"ano": resolved_ano, "turno": turno, "uf": uf, "cargo": cargo, "municipio": municipio}
    data = run_analytics_query(request, "/v1/analytics/cor-raca-comparativo", filters, lambda: get_service().cor_raca_comparativo(ano=resolved_ano, turno=turno, uf=uf, cargo=cargo, municipio=municipio), cache_ttl_seconds=MEMORY_CACHE_TTL_BY_ENDPOINT["/v1/analytics/cor-raca-comparativo"])
    return CorRacaComparativoResponse(**data)


@router.get("/v1/analytics/ocupacao-genero", response_model=OccupationGenderResponse, responses=ERROR_RESPONSES)
def analytics_occupation_gender(request: Request, ano: int | None = None, year: int | None = None, turno: int | None = Query(default=None, ge=1, le=2), uf: str | None = Query(default=None, min_length=2, max_length=2), cargo: str | None = None, municipio: str | None = None, somente_eleitos: bool = False) -> OccupationGenderResponse:
    resolved_ano = resolve_year_param(ano=ano, year=year)
    filters = {"ano": resolved_ano, "turno": turno, "uf": uf, "cargo": cargo, "municipio": municipio, "somente_eleitos": somente_eleitos}
    items = run_analytics_query(request, "/v1/analytics/ocupacao-genero", filters, lambda: get_service().occupation_gender_distribution(ano=resolved_ano, turno=turno, uf=uf, cargo=cargo, municipio=municipio, somente_eleitos=somente_eleitos), cache_ttl_seconds=MEMORY_CACHE_TTL_BY_ENDPOINT["/v1/analytics/ocupacao-genero"])
    return OccupationGenderResponse(items=items)


@router.get("/v1/analytics/idade", response_model=AgeStatsResponse, responses=ERROR_RESPONSES)
def analytics_age(request: Request, ano: int | None = None, year: int | None = None, turno: int | None = Query(default=None, ge=1, le=2), uf: str | None = Query(default=None, min_length=2, max_length=2), cargo: str | None = None, municipio: str | None = None, somente_eleitos: bool = True) -> AgeStatsResponse:
    resolved_ano = resolve_year_param(ano=ano, year=year)
    filters = {"ano": resolved_ano, "turno": turno, "uf": uf, "cargo": cargo, "municipio": municipio, "somente_eleitos": somente_eleitos}
    data = run_analytics_query(request, "/v1/analytics/idade", filters, lambda: get_service().age_stats(ano=resolved_ano, turno=turno, uf=uf, cargo=cargo, municipio=municipio, somente_eleitos=somente_eleitos), cache_ttl_seconds=MEMORY_CACHE_TTL_BY_ENDPOINT["/v1/analytics/idade"])
    return AgeStatsResponse(**data)


@router.get("/v1/analytics/serie-temporal", response_model=TimeSeriesResponse, responses=ERROR_RESPONSES)
def analytics_time_series(request: Request, metric: str = Query(default="votos_nominais", description="Valores: votos_nominais, candidatos, eleitos, registros"), turno: int | None = Query(default=None, ge=1, le=2), uf: str | None = Query(default=None, min_length=2, max_length=2), cargo: str | None = None, municipio: str | None = None, somente_eleitos: bool = False) -> TimeSeriesResponse:
    filters = {"metric": metric, "turno": turno, "uf": uf, "cargo": cargo, "municipio": municipio, "somente_eleitos": somente_eleitos}
    items = run_analytics_query(request, "/v1/analytics/serie-temporal", filters, lambda: get_service().time_series(metric=metric, turno=turno, uf=uf, cargo=cargo, municipio=municipio, somente_eleitos=somente_eleitos), cache_ttl_seconds=MEMORY_CACHE_TTL_BY_ENDPOINT["/v1/analytics/serie-temporal"])
    if not items:
        raise HTTPException(status_code=400, detail="metric invalida ou coluna ausente no dataset")
    return TimeSeriesResponse(metric=metric, items=items)


@router.get("/v1/analytics/ranking", response_model=RankingResponse, responses=ERROR_RESPONSES)
def analytics_ranking(request: Request, group_by: str = Query(default="partido", description="Valores: candidato, partido, cargo, uf"), metric: str = Query(default="votos_nominais", description="Valores: votos_nominais, candidatos, eleitos, registros"), ano: int | None = None, year: int | None = None, turno: int | None = Query(default=None, ge=1, le=2), uf: str | None = Query(default=None, min_length=2, max_length=2), cargo: str | None = None, municipio: str | None = None, somente_eleitos: bool = False, top_n: int | None = Query(default=None, ge=1, le=settings.max_top_n, description="Quantidade de itens (padrao 20, maximo 100). Sem ele a lista e cortada nos 20 primeiros."), page_size: int | None = Query(default=None, ge=1, le=settings.max_top_n, description="Sinonimo de top_n.")) -> RankingResponse:
    resolved_ano = resolve_year_param(ano=ano, year=year)
    if top_n is not None and page_size is not None and int(top_n) != int(page_size):
        raise HTTPException(status_code=400, detail="Parametros conflitantes: top_n e page_size com valores diferentes.")
    effective_top_n = top_n or page_size or settings.default_top_n
    filters = {"group_by": group_by, "metric": metric, "ano": resolved_ano, "turno": turno, "uf": uf, "cargo": cargo, "municipio": municipio, "somente_eleitos": somente_eleitos, "top_n": effective_top_n}
    items = run_analytics_query(request, "/v1/analytics/ranking", filters, lambda: get_service().ranking(group_by=group_by, metric=metric, ano=resolved_ano, turno=turno, uf=uf, cargo=cargo, municipio=municipio, somente_eleitos=somente_eleitos, top_n=effective_top_n), cache_ttl_seconds=MEMORY_CACHE_TTL_BY_ENDPOINT["/v1/analytics/ranking"])
    if not items:
        raise HTTPException(status_code=400, detail="group_by/metric invalido ou coluna ausente no dataset")
    return RankingResponse(group_by=group_by, metric=metric, top_n=effective_top_n, items=items)


@router.get("/v1/analytics/mapa-uf", response_model=UFMapResponse, responses=ERROR_RESPONSES)
def analytics_uf_map(request: Request, metric: str = Query(default="votos_nominais", description="Valores: votos_nominais, candidatos, eleitos, registros"), ano: int | None = None, year: int | None = None, turno: int | None = Query(default=None, ge=1, le=2), cargo: str | None = None, municipio: str | None = None, somente_eleitos: bool = False) -> UFMapResponse:
    resolved_ano = resolve_year_param(ano=ano, year=year)
    filters = {"metric": metric, "ano": resolved_ano, "turno": turno, "cargo": cargo, "municipio": municipio, "somente_eleitos": somente_eleitos}
    items = run_analytics_query(request, "/v1/analytics/mapa-uf", filters, lambda: get_service().uf_map(metric=metric, ano=resolved_ano, turno=turno, cargo=cargo, municipio=municipio, somente_eleitos=somente_eleitos), cache_ttl_seconds=MEMORY_CACHE_TTL_BY_ENDPOINT["/v1/analytics/mapa-uf"])
    if not items:
        raise HTTPException(status_code=400, detail="metric invalida ou coluna ausente no dataset")
    return UFMapResponse(metric=metric, items=items)


@router.get("/v1/analytics/vagas-oficiais", response_model=OfficialVacanciesResponse, responses=ERROR_RESPONSES)
def analytics_official_vacancies(request: Request, group_by: str = Query(default="cargo", description="Valores: cargo, uf, municipio"), ano: int | None = None, year: int | None = None, turno: int | None = Query(default=None, ge=1, le=2), uf: str | None = Query(default=None, min_length=2, max_length=2), cargo: str | None = None, municipio: str | None = None) -> OfficialVacanciesResponse:
    resolved_ano = resolve_year_param(ano=ano, year=year)
    filters = {"group_by": group_by, "ano": resolved_ano, "turno": turno, "uf": uf, "cargo": cargo, "municipio": municipio}
    data = run_analytics_query(request, "/v1/analytics/vagas-oficiais", filters, lambda: get_service().official_vacancies(group_by=group_by, ano=resolved_ano, turno=turno, uf=uf, cargo=cargo, municipio=municipio), cache_ttl_seconds=MEMORY_CACHE_TTL_BY_ENDPOINT["/v1/analytics/vagas-oficiais"])
    if not data.get("items"):
        raise HTTPException(status_code=400, detail="group_by invalido, coluna ausente no dataset ou combinacao sem vagas oficiais (ex.: group_by=municipio para cargo nao municipal).")
    return OfficialVacanciesResponse(**data)


@router.get("/v1/analytics/polarizacao", response_model=PolarizacaoResponse, responses=ERROR_RESPONSES)
def analytics_polarizacao(request: Request, uf: str | None = Query(default=None, min_length=2, max_length=2), ano: int | None = None, year: int | None = None, map_mode: str | None = Query(default=None), ano_governador: int | None = None, turno_governador: int | None = Query(default=None, ge=1, le=2), ano_municipal: int | None = None, turno_municipal: int | None = Query(default=None, ge=1, le=2)) -> PolarizacaoResponse:
    resolved_ano = resolve_year_param(ano=ano, year=year)
    mode = (map_mode or "").strip().lower()
    if resolved_ano is not None:
        if mode == "statebygovernor" and ano_governador is None:
            ano_governador = resolved_ano
        elif mode == "municipalitybymayor" and ano_municipal is None:
            ano_municipal = resolved_ano
        elif ano_governador is None and ano_municipal is None:
            ano_governador = resolved_ano
            ano_municipal = resolved_ano
    filters = {"uf": uf, "ano_governador": ano_governador, "turno_governador": turno_governador, "ano_municipal": ano_municipal, "turno_municipal": turno_municipal, "map_mode": mode}
    data = run_analytics_query(request, "/v1/analytics/polarizacao", filters, lambda: get_service().polarizacao(uf=uf, ano_governador=ano_governador, turno_governador=turno_governador, ano_municipal=ano_municipal, turno_municipal=turno_municipal, map_mode=map_mode), cache_ttl_seconds=MEMORY_CACHE_TTL_BY_ENDPOINT["/v1/analytics/polarizacao"])
    return PolarizacaoResponse(**data)
