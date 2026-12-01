from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = "MeuCandidato Analytics API"
    app_version: str = "1.0.0"
    analytics_engine: str = "duckdb"
    analytics_data_path: str = "data/curated/analytics.parquet"
    analytics_encoding: str = "utf-8"
    analytics_separator: str = ","
    prefer_parquet_if_available: bool = True
    default_top_n: int = 20
    max_top_n: int = 100
    r2_account_id: str | None = None
    r2_access_key_id: str | None = None
    r2_secret_access_key: str | None = None
    r2_bucket: str | None = None
    r2_object_key_csv: str = "latest/analytics.csv"
    r2_object_key_parquet: str = "latest/analytics.parquet"
    r2_object_key_candidate_history: str = "latest/candidate_history.parquet"
    r2_object_key_electorate_profile: str = "latest/electorate_profile.parquet"
    r2_object_key_candidate_photos: str = "latest/candidate_photos.parquet"
    r2_endpoint: str | None = None
    r2_region_name: str = "auto"
    rate_limit_enabled: bool = True
    rate_limit_window_seconds: int = 60
    rate_limit_max_requests_per_ip: int = 120
    # BFF do site: um ou mais tokens (separados por virgula) com cota propria por janela.
    # Vazio = recurso desligado (cabecalho X-Service-Token passa a ser rejeitado com 401).
    service_tokens: str | None = None
    rate_limit_max_requests_per_service_token: int = 3000
    analytics_cache_ttl_seconds: int = 60
    analytics_top_candidates_cache_ttl_seconds: int = 45
    analytics_search_cache_ttl_seconds: int = 15552000
    analytics_vote_history_cache_ttl_seconds: int = 31536000
    analytics_cache_max_entries: int = 256
    analytics_cache_max_total_mb: int = 16
    analytics_cache_max_entry_kb: int = 256
    analytics_cache_log_metrics: bool = True
    analytics_broad_query_max_page_size: int = 50
    duckdb_materialize_table: bool = False
    duckdb_create_indexes: bool = False
    duckdb_memory_limit_mb: int = 384
    duckdb_threads: int = 1
    duckdb_database_path: str = "/tmp/meucandidato_analytics.duckdb"
    r2_connect_timeout_seconds: int = 5
    r2_read_timeout_seconds: int = 30
    redis_url: str | None = None
    redis_enabled: bool = False
    redis_socket_timeout_seconds: float = 1.0
    # Eleicoes encerradas nao mudam; a chave ja e versionada pelo snapshot, entao o TTL
    # pode ser longo. Troca de snapshot invalida pela versao, sem FLUSHALL.
    analytics_closed_cache_ttl_seconds: int = 604800
    single_flight_wait_seconds: float = 60.0
    cache_warmup_enabled: bool = False
    cache_warmup_years: str = "2022,2024,2026"
    cache_warmup_delay_seconds: float = 5.0
    # Fotos oficiais 2006-2022 hospedadas no proprio storage (scripts/build_candidate_photos.py).
    # Vazio = desligado: a API segue sem foto para esses anos. Ex.: https://fotos.exemplo.com
    photos_base_url: str | None = None
    photos_object_prefix: str = "fotos"
    live_results_base_url: str = "https://resultados.tse.jus.br"
    live_results_timeout_seconds: int = 10
    live_results_redis_ttl_seconds: int = 10
    # 2026: o TSE separa a eleicao federal (Presidente) da estadual (demais cargos).
    live_results_elections_json: str = (
        '{"2024":{"1":619,"2":620},'
        '"2026":{"1":{"federal":6257,"estadual":6259},"2":{"federal":6258,"estadual":6260}}}'
    )


settings = Settings()
