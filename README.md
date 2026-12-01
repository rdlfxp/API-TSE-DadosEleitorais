# API MeuCandidato (iOS Analytics)
[![CI](https://github.com/rdlfxp/API-TSE-DadosEleitorais/actions/workflows/ci.yml/badge.svg)](https://github.com/rdlfxp/API-TSE-DadosEleitorais/actions/workflows/ci.yml)

Projeto limpo para backend mobile-first: FastAPI + analytics em JSON para app iOS (Swift/SwiftUI).

## 1) Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## 2) Dados

Organizacao recomendada:

- `data/raw/<ano>/...csv`: arquivos brutos do TSE (entrada)
- `data/curated/analytics.csv`: artefato legado/publicado junto do snapshot
- `data/curated/quality_report.json`: relatorio de qualidade da consolidacao

Por padrao, a API carrega `data/curated/analytics.parquet`. Quando presente,
`data/curated/candidate_history.parquet` e usado automaticamente como indice
compacto dos endpoints de historico e comparacao.

Você pode configurar via `.env`:

```env
ANALYTICS_ENGINE=duckdb
ANALYTICS_DATA_PATH=data/curated/analytics.parquet
ANALYTICS_SEPARATOR=,
ANALYTICS_ENCODING=utf-8
RATE_LIMIT_ENABLED=true
RATE_LIMIT_WINDOW_SECONDS=60
RATE_LIMIT_MAX_REQUESTS_PER_IP=120
SERVICE_TOKENS=                      # tokens do BFF do site, separados por virgula (vazio = desligado)
RATE_LIMIT_MAX_REQUESTS_PER_SERVICE_TOKEN=3000
REDIS_ENABLED=true
REDIS_URL=redis://redis:6379/0
```

Quando a stack sobe via `docker-compose`, o projeto agora inclui um Redis com persistencia **RDB** usando volume Docker em `/data`. Os snapshots sao gravados como `dump.rdb` e o Redis continua usando TTL por chave para cache e rate limiting.

Configuracao padrao do snapshot:

- salva se houver ao menos 1 mudanca em 900 segundos
- salva se houver ao menos 10 mudancas em 300 segundos
- salva se houver ao menos 10000 mudancas em 60 segundos

Para volume alto (produção), prefira `analytics.parquet` com DuckDB:

```env
ANALYTICS_ENGINE=duckdb
ANALYTICS_DATA_PATH=data/curated/analytics.parquet
PREFER_PARQUET_IF_AVAILABLE=true
```

Se o arquivo local não existir, a API pode baixar automaticamente do Cloudflare R2 na inicialização:

```env
R2_ACCOUNT_ID=seu_account_id
R2_ACCESS_KEY_ID=seu_access_key
R2_SECRET_ACCESS_KEY=sua_secret_key
R2_BUCKET=tse-curated
R2_OBJECT_KEY_PARQUET=latest/analytics.parquet
R2_OBJECT_KEY_CANDIDATE_HISTORY=latest/candidate_history.parquet
R2_CONNECT_TIMEOUT_SECONDS=5
R2_READ_TIMEOUT_SECONDS=30
```

Com `PREFER_PARQUET_IF_AVAILABLE=true`, o bootstrap baixa
`latest/analytics.parquet` e tenta baixar o indice historico configurado. Se o
indice ainda nao existir, a API continua funcional usando o arquivo principal.

## Compatibilidade de parâmetros de ano

Os endpoints de analytics aceitam tanto `ano` quanto `year`.
Se ambos forem enviados com valores diferentes, a API retorna `400`.
Para recortes com disputa em 2 turnos, envie `turno` explicitamente para evitar ambiguidade entre voto oficial do turno e total consolidado.

## Contrato de identidade

Nos endpoints que retornam dados de candidato, os campos de identidade seguem esta regra:

- `candidate_id`: identificador de consulta da rota.
- `source_id`: origem do registro eleitoral retornado.
- `nr_cpf_candidato`: CPF do candidato quando disponivel. No endpoint de historico, ele e a chave preferencial de consulta e expansao do historico.
- `person_id`: identidade estavel da pessoa. Ordem de prioridade: ID do historico oficial do TSE (`HISTORICO_CANDIDATURA_ID`), CPF e, por ultimo, nome + data de nascimento. E o mesmo em todas as rotas; informar `nr_cpf_candidato` no `vote-history` so ajuda a localizar a pessoa, nao muda o `person_id`.
- `canonical_candidate_id`: identidade canonica interna da API. Hoje espelha `person_id` e nunca volta a ser `candidate_id`.

Observacoes:

- `SQ_CANDIDATO` e `NR_CANDIDATO` nao sao usados como identidade historica da pessoa.
- `SQ_CANDIDATO` **nao e unico** em 2002, 2006 e 2008: repete entre UFs e municipios (em 2006 sao 3.165 SQs
  para 19.303 candidaturas). Por isso `normalize.py` e `merge_curated_year.py` juntam consulta e historico
  por (ano, SQ, escopo), onde escopo = `BR` (Presidente), codigo do municipio (cargos municipais) ou UF
  (demais). Antes, CPF, genero e id de historico de uma pessoa eram colados em todas as outras com o mesmo
  SQ. No `vote-history`, o `candidate_id` casa primeiro por SQ e so depois por numero, CPF ou nome, e
  `state` vem como `BR` para Presidente.
- **Reconstruir 2002, 2006 e 2008** (a base publicada tem esses anos com votos inflados e ids misturados).
  O arquivo de historico oficial fica em `raw/2026`, entao o Data Refresh por `incremental_year` nao serve
  para anos antigos; rode localmente (precisa de `pyarrow`), baixando antes a base do R2:
  ```bash
  python scripts/download_curated_from_r2.py ...
  for Y in 2002 2006 2008; do
    python scripts/normalize.py --raw-dir data/raw --years $Y --chunk-size 250000 \
      --historico data/raw/2026/historico_candidatura_2026_BRASIL.csv \
      --output data/curated/analytics_$Y.parquet --report data/curated/quality_report_$Y.json
    python scripts/merge_curated_year.py --base data/curated/analytics.parquet \
      --year-file data/curated/analytics_$Y.parquet --target-year $Y \
      --historico data/raw/2026/historico_candidatura_2026_BRASIL.csv \
      --output data/curated/analytics.next.parquet --report data/curated/quality_report.json \
      --manifest data/curated/manifest.json
    mv data/curated/analytics.next.parquet data/curated/analytics.parquet
    mv data/curated/candidate_history.next.parquet data/curated/candidate_history.parquet
  done
  ```
  Confira antes de publicar: total de votos por ano e cargo igual ao do TSE, e `CPFs com mais de um nome`
  perto de zero.
- **Perfil do eleitorado** (`GET /v1/candidates/{id}/electorate-profile`): vem de `electorate_profile.parquet`, gerado do
  perfil do eleitorado do TSE e publicado ao lado da base (R2: `latest/electorate_profile.parquet`):
  ```bash
  python scripts/build_electorate_profile.py --years 2000 2002 2004 2006 2008 2010 2012 2014 2016 2018 2020 2022 2024 2026
  ```
  O TSE nao publica faixa etaria em 2000-2006 (a rota informa `unavailable: ["idade", ...]`).
  Sem o arquivo, a rota responde `basis: "indisponivel"` (nao usa mais o perfil do proprio candidato). Para uma
  eleicao nova, rode so o ano novo com `--merge`.
- **Fotos 2006-2022** (`foto_url` em `GET /v1/candidates/{id}/summary`): o TSE publica pacotes
  `foto_cand<ano>_<UF>_div.zip` (de 2004 a 2022; 2000 e 2002 nao tem). `scripts/build_candidate_photos.py` baixa
  devagar (pausa entre arquivos e retomada), converte para JPEG de ate 360 px (as fotos de 2020/2022 caem de ~27 KB
  para ~6 KB; as antigas ja sao ~5 KB), grava `fotos/<ano>/<uf>/[<ue>/]<sq>.jpg` e gera
  `candidate_photos.parquet` (so o indice `ano, uf, ue, sq`; R2: `latest/candidate_photos.parquet`).
  ```bash
  pip install -r requirements-photos.txt
  python scripts/build_candidate_photos.py --years 2018 2022 --pause 5 --upload    # R2_* no ambiente ou flags
  python scripts/build_candidate_photos.py --years 2020 --ufs SP --upload           # um ano/UF por vez, se preferir
  ```
  - A chave e `(ano, UF, UE, SQ)`: nos anos antigos o SQ se repete entre municipios (em 2004 o nome do arquivo traz o
    UE do municipio). Presidente fica no pacote `BR`; a API tenta `BR` so para Presidente/Vice.
  - A API **nao serve imagem**: devolve so a URL (`PHOTOS_BASE_URL` + `fotos/...`) quando o indice tem a foto, senao
    `null` (o app nunca pede uma foto que da 404). A consulta ao indice e pontual (~0,5 ms) e entra no cache do
    `summary`. Os objetos sao imutaveis (`Cache-Control: public, max-age=31536000, immutable`); sirva o bucket por um
    dominio publico (R2 com dominio proprio) e configure `PHOTOS_BASE_URL`. Sem a variavel ou sem o arquivo, a API
    segue como antes (so fotos do TSE ao vivo, 2024 e 2026).
  - `--upload` envia cada (ano, UF) antes de entrar no indice. Sem `--upload` o indice inclui tudo o que foi
    processado localmente. Reexecutar pula o que ja foi feito (`--force` reprocessa).
  - O refresh de dados (`data-refresh.yml`) baixa e republica o indice junto com os demais arquivos.
- O TSE so publica o historico oficial (`tse-history:...`) de quem esta na base de 2026. As demais
  candidaturas recebem o id sintetico `tse-candidate:ANO:SQ`, que vale por ano e quebraria a identidade
  (ex.: Lula em 2002). Na publicacao, `scripts/link_person_identities.py` troca o id sintetico pelo oficial
  quando o **nome** (sem acento) bate e CPF valido ou data de nascimento tambem batem, e o id oficial e unico.
  O `merge_curated_year.py` ja roda essa etapa. Para corrigir uma base ja publicada (gera tambem o
  `candidate_history`):
  `python scripts/link_person_identities.py --input data/curated/analytics.parquet --output data/curated/analytics.linked.parquet`.
- No `vote-history`, a API nao expande mais historico por nome completo, nome de urna ou data de nascimento.
- O historico multi-ano/multicargo so e expandido quando existe `NR_CPF_CANDIDATO`.
- Quando o candidato nao e encontrado no recorte consultado, `source_id`, `canonical_candidate_id` e `person_id` ficam como `null`.

## 3) Run

```bash
uvicorn app.main:app --reload
```

### 3.1) Profiling de custo por endpoint

Para medir RAM e CPU endpoint por endpoint, rode:

```bash
python3 scripts/profile_endpoint_costs.py
```

O script sobe um servidor local, executa cada rota de forma isolada e mostra:

- `duration_ms`
- `rss_before_mb`
- `rss_peak_mb`
- `rss_after_mb`
- `cpu_peak_pct`

Se a API já estiver rodando, use `--base-url` e informe `--pid`.

## 4) Normalizacao multi-ano (2000-2026)

### 4.1) Fluxo recomendado (auto descoberta em `data/raw`)

Estruture os arquivos:

```text
data/raw/
  2014/
    consulta_cand_2014_*.csv
    votacao_candidato_munzona_2014_*.csv
  2018/
    consulta_cand_2018_*.csv
    votacao_candidato_munzona_2018_*.csv
  2022/
    consulta_cand_2022_*.csv
    votacao_candidato_munzona_2022_*.csv
```

Gere a base consolidada:

```bash
python3 scripts/normalize.py \
  --raw-dir data/raw \
  --years 2014 2018 2022 \
  --votacao-pattern '*votacao_candidato*munzona*.csv' \
  --consulta-pattern '*consulta_cand*.csv' '*consulta_vagas*.csv' \
  --exclude-pattern '*.DS_Store' '*classificado*.csv' \
  --output data/curated/analytics.csv \
  --report data/curated/quality_report.json
```

Parquet opcional (melhor performance em volume alto):

```bash
pip install pyarrow
python3 scripts/normalize.py \
  --raw-dir data/raw \
  --years 2000 2002 2004 2006 2008 2010 2012 2014 2016 2018 2020 2022 2024 2026 \
  --output data/curated/analytics.parquet \
  --report data/curated/quality_report.json
```

### 4.1.1) Atualizacao incremental de 2026

Para 2026, normalize primeiro apenas a nova particao com as cinco fontes
oficiais (candidatos, complemento, historico, vagas e votacao por
municipio/zona). Depois mescle com o Parquet historico. A mesclagem substitui
uma eventual particao 2026, enriquece anos anteriores com o identificador do
historico oficial e gera o indice compacto usado pela API:

O snapshot de 2026 deve refletir exatamente os turnos presentes no arquivo de
votacao do TSE. Enquanto apenas o primeiro turno estiver publicado, os campos
de segundo turno permanecem nulos, sem projecoes ou preenchimento artificial.

```bash
python scripts/normalize.py \
  --raw-dir data/raw \
  --years 2026 \
  --chunk-size 250000 \
  --output data/curated/analytics_2026.parquet \
  --report data/curated/quality_report_2026.json \
  --manifest data/curated/manifest_2026.json \
  --quality-gate

python scripts/merge_curated_year.py \
  --base data/curated/analytics.parquet \
  --year-file data/curated/analytics_2026.parquet \
  --target-year 2026 \
  --historico data/raw/2026/historico_candidatura_2026_BRASIL.csv \
  --output data/curated/analytics.with-2026.parquet \
  --report data/curated/quality_report.with-2026.json \
  --manifest data/curated/manifest.with-2026.json
```

Valide o arquivo separado antes de promovê-lo para
`data/curated/analytics.parquet`. O indice correspondente e gerado como
`candidate_history.with-2026.parquet`; ao promover, use o nome
`candidate_history.parquet`.

Para integrar outras variacoes de planilha de votacao, adicione mais padroes:

```bash
python3 scripts/normalize.py \
  --raw-dir data/raw \
  --years 2000 2002 2004 2006 2008 2010 2012 2014 2016 2018 2020 2022 2024 2026 \
  --votacao-pattern '*votacao_candidato*munzona*.csv' '*votacao_candidato*.csv' \
  --consulta-pattern '*consulta_cand*.csv' '*consulta_vagas*.csv'
```

### 4.2) Fluxo manual (arquivos explicitos)

Use quando quiser controlar exatamente quais CSVs entram:

```bash
python3 scripts/normalize.py \
  --votacao /caminho/votacao_candidato_munzona_2014_*.csv /caminho/votacao_candidato_munzona_2018_*.csv /caminho/votacao_candidato_munzona_2022_*.csv \
  --consulta /caminho/consulta_cand_2014_*.csv /caminho/consulta_cand_2018_*.csv /caminho/consulta_cand_2022_*.csv \
  --output data/curated/analytics.csv \
  --report data/curated/quality_report.json
```

Notas:
- O script assume padrao TSE (`sep=';'`, `encoding='latin1'`).
- Se `consulta_cand` nao for enviada, ainda gera arquivo normalizado com colunas disponiveis.
- A API passa a funcionar para qualquer ano/cargo disponivel no arquivo final.
- O relatorio JSON traz checagens por ano: colunas faltantes, nulos criticos, duplicidade e total de votos.

Quality gate (bloqueio por qualidade):

```bash
python3 scripts/normalize.py \
  --raw-dir data/raw \
  --years 2018 2022 \
  --output data/curated/analytics.csv \
  --report data/curated/quality_report.json \
  --quality-gate \
  --max-duplicate-rows 0 \
  --max-negative-votes 0 \
  --max-required-null-rate 0.02
```

Se reprovar no gate, o script encerra com codigo `2` e nao grava o arquivo de saida.

## 5) Endpoints para iOS

- `GET /health`
- `GET /metrics` (observabilidade)
- `GET /v1/analytics/filtros` (`200`, `503`)
- `GET /v1/analytics/municipios?uf=SP&ano=2024` (`200`, `422`, `503`): municipios da UF com codigo TSE, codigo IBGE e `segundo_turno` (Prefeito no `ano`)
- `GET /v1/analytics/overview?ano=2022&uf=SP&cargo=Deputado%20Estadual` (`200`, `422`, `503`)
- `GET /v1/analytics/top-candidatos?ano=2022&turno=2&uf=SP&cargo=Deputado%20Estadual&top_n=20` (`200`, `422`, `503`)
  - `somente_eleitos=true` filtra no servidor (candidato com alguma linha eleita, no ultimo turno do cargo quando `turno` nao e informado).
- `GET /v1/analytics/candidatos/search?q=candidato&ano=2022&turno=2&uf=SP&cargo=Deputado%20Estadual&page=1&page_size=20` (`200`, `422`, `503`)
  - `q` casa por nome de registro, **nome de urna** (`nm_urna_candidato` vem no item) e, quando so tem digitos, pelo **numero exato** do candidato; sem acento e sem diferenciar caixa.
  - Sem `uf`, `cargo` ou `partido`, a busca exige 4+ caracteres (ou um numero); abaixo disso devolve lista vazia sem consultar a base.
  - Consulta o indice compacto `candidate_history` (uma linha por candidato), nao a tabela por zona.
- `GET /v1/analytics/distribuicao?group_by=genero&ano=2022&uf=SP` (`200`, `400`, `422`, `503`)
- `GET /v1/analytics/distribuicao?group_by=status&ano=2022&uf=SP&cargo=Senador` (`200`, `400`, `422`, `503`)
- `GET /v1/analytics/cor-raca-comparativo?ano=2022&uf=SP` (`200`, `422`, `503`)
- `GET /v1/analytics/ocupacao-genero?ano=2022&uf=SP&somente_eleitos=false` (`200`, `422`, `503`)
- `GET /v1/analytics/idade?ano=2022&uf=SP&cargo=Deputado%20Estadual` (`200`, `422`, `503`)
- `GET /v1/analytics/serie-temporal?metric=votos_nominais&uf=SP&cargo=Deputado%20Estadual` (`200`, `400`, `422`, `503`)
- `GET /v1/analytics/ranking?group_by=partido&metric=votos_nominais&ano=2022&uf=SP&top_n=10` (`200`, `400`, `422`, `503`)
  - Sem `top_n` a lista e cortada nos 20 primeiros (Camara 2022 tem 25+ partidos). `page_size` e sinonimo de `top_n`; valores diferentes dao `400`.
- `GET /v1/analytics/mapa-uf?metric=votos_nominais&ano=2022&cargo=Deputado%20Estadual` (`200`, `400`, `422`, `503`)
- `GET /v1/analytics/vagas-oficiais?ano=2024&uf=SP&group_by=cargo` (`200`, `400`, `422`, `503`)
- `GET /v1/analytics/polarizacao?uf=SP&ano_governador=2022&ano_municipal=2024` (`200`, `422`, `503`)

`eleitos` e `candidatos` (em `/overview`, `/ranking`, `/serie-temporal` e `/mapa-uf`) contam **candidaturas distintas**
(pessoa + ano + cargo + UF, e municipio nos cargos municipais), nao linhas: a base repete a mesma pessoa por zona,
por municipio e por turno. Em `/overview` de uma UF ou municipio sem `cargo`, o Presidente (cargo nacional) nao entra
em `total_eleitos`. `total_votos_nominais` continua sendo a soma de votos das linhas do recorte; some cargos e turnos
diferentes apenas com cuidado, pois nao representa "votos" de uma disputa.

`group_by` aceitos em `/distribuicao`: `status`, `genero`, `instrucao`, `cor_raca`, `estado_civil`, `ocupacao`, `cargo`, `uf`.
`metric` aceitos em `/serie-temporal`, `/ranking`, `/mapa-uf`: `votos_nominais`, `candidatos`, `eleitos`, `registros`.
`group_by` aceitos em `/ranking`: `candidato`, `partido`, `cargo`, `uf`.
`group_by` aceitos em `/vagas-oficiais`: `cargo`, `uf`, `municipio`.

### Token de servico (BFF do site)

O BFF do site (Cloudflare Workers) envia `X-Service-Token: <token>` e passa a ter uma cota propria
(`RATE_LIMIT_MAX_REQUESTS_PER_SERVICE_TOKEN` por janela), separada da cota por IP do app iOS.

- O token so muda a cota; os dados continuam publicos. Nao ha acesso extra.
- `SERVICE_TOKENS` aceita varios tokens separados por virgula: para girar, publique o novo, troque no Worker, remova o antigo.
- Token presente e invalido (ou `SERVICE_TOKENS` vazio): `401`, sem cair na cota por IP, para que erro de configuracao apareca logo.
- O contador usa um rotulo derivado (hash) do token; o token nunca vai para log nem para o Redis.
- Gere com `python -c "import secrets; print(secrets.token_urlsafe(32))"` e guarde como secret do Worker, nunca no navegador.

### Contrato de erro (padrao)

Todas as rotas de analytics retornam erro no formato:

```json
{
  "message": "descricao do erro"
}
```

Casos comuns:
- `400`: regra de negocio invalida (ex.: `group_by` nao suportado)
- `401`: cabecalho `X-Service-Token` presente, mas invalido (ou recurso desligado)
- `422`: parametros de consulta invalidos
- `429`: limite de requisicoes excedido (por IP, ou por token de servico)
- `503`: base analytics indisponivel

## 6) Contrato `/v1` (exemplos)

Base path: `/v1/analytics`

### `GET /filtros`

Resposta `200`:

```json
{
  "anos": [2018, 2022],
  "ufs": ["RJ", "SP"],
  "cargos": ["Deputado Estadual", "Senador"]
}
```

Erro `503`:

```json
{
  "message": "Base analytics indisponivel. Ajuste ANALYTICS_DATA_PATH ou coloque o arquivo em data/curated/analytics.parquet (ou .csv)."
}
```

### `GET /overview?ano=2022&uf=SP&cargo=Deputado%20Estadual`

Resposta `200`:

```json
{
  "total_registros": 1924,
  "total_candidatos": 1924,
  "total_eleitos": 94,
  "total_votos_nominais": 22791543
}
```

Erro `422`:

```json
{
  "message": "Parametros de consulta invalidos."
}
```

### `GET /top-candidatos?ano=2022&uf=SP&cargo=Deputado%20Estadual&top_n=3`

Resposta `200`:

```json
{
  "top_n": 3,
  "items": [
    {
      "candidato": "Nome Candidato",
      "partido": "ABC",
      "cargo": "Deputado Estadual",
      "uf": "SP",
      "turno_referencia": 1,
      "latest_vote_round": 1,
      "latest_vote_value": 123456,
      "votos": 123456,
      "situacao": "ELEITO"
    }
  ]
}
```

Quando a disputa tem mais de um turno, o campo `turno_referencia` indica qual turno foi usado para o total exibido em `votos`.
Se o recorte vier sem `turno`, a API usa a ultima votação valida do pleito e nao soma 1º + 2º turno.
O payload também expõe `latest_vote_round` e `latest_vote_value` como referencia explicita do valor retornado.

### `GET /candidates/{id}/summary?year=2024&state=SP&office=Prefeito`

O resumo do candidato agora diferencia voto oficial do turno de referência e total consolidado.

Campos novos:

- `turno_referencia`: turno usado como base do `latest_election.votes`
- `latest_vote_round`: alias explicito do turno efetivamente usado
- `latest_vote_value`: valor de votos efetivamente usado como referencia
- `votos_primeiro_turno`: votos do 1º turno, quando existirem
- `votos_segundo_turno`: votos do 2º turno, quando existirem
- `votos_consolidados`: soma de todos os votos no ano/recorte

Exemplo:

```json
{
  "candidate_id": "4",
  "turno_referencia": 2,
  "votos_primeiro_turno": 500000,
  "votos_segundo_turno": 550000,
  "votos_consolidados": 1050000,
  "latest_election": {
    "year": 2024,
    "turno_referencia": 2,
    "votes": 550000,
    "vote_share": 55.12,
    "state_rank": 1
  }
}
```

### `GET /candidates/{id}/vote-history?state=SP&office=Prefeito`

O histórico eleitoral passa a seguir a pessoa de forma consistente, sem ficar preso apenas ao cargo atual.
Quando o CPF é informado, ele é a chave preferencial da consulta.
Cada ano aparece apenas uma vez no retorno; quando ha duplicidade de origem para o mesmo pleito, a API consolida o snapshot mais relevante daquele ano.

Exemplo de item:

```json
{
  "year": 2024,
  "votes": 550000,
  "vote_share": 55.12,
  "round": 2,
  "turno_referencia": 2,
  "office": "Prefeito",
  "state": "SP",
  "nr_cpf_candidato": "12345678901",
  "canonical_candidate_id": "person:..."
}
```

## Notas de Migração

- `turno=None` agora significa "ultima votação valida do pleito" e o backend nao soma 1º + 2º turno por padrão.
- Os módulos legados `app/services/analytics_service.py` e `app/services/duckdb_analytics_service.py` continuam ativos como wrappers de compatibilidade.
- Os campos `latest_vote_round` e `latest_vote_value` documentam explicitamente o valor retornado quando o turno nao é informado.

### `GET /polarizacao?uf=SP&ano_governador=2022&ano_municipal=2024`

Resposta `200`:

```json
{
  "federal": [
    {
      "uf": "SP",
      "partido": "PL",
      "espectro": "direita",
      "votos": 1000000,
      "status": "ELEITO",
      "eleito": true,
      "ano": 2022,
      "turno": 2
    }
  ],
  "municipal_brasil": [
    {
      "uf": "SP",
      "espectro": "esquerda",
      "partido_representativo": "PT",
      "total_prefeitos": 645,
      "ano": 2024
    }
  ],
  "municipal_uf": [
    {
      "uf": "SP",
      "municipio": "SAO PAULO",
      "partido": "PT",
      "espectro": "esquerda",
      "votos": 500000,
      "status": "ELEITO",
      "eleito": true,
      "ano": 2024,
      "turno": 2
    }
  ]
}
```

Em `municipal_uf` entram apenas prefeitos **eleitos** (um por municipio). Municipios sem prefeito eleito (eleicao
anulada ou pendente) saem em `municipal_sem_resultado` (`uf`, `municipio`, `status`, `ano`, `turno`) e nao entram nas
contagens de `municipal_brasil`; `total_prefeitos` continua usando o total oficial de vagas.

Erro `422` (ex.: `top_n > 100`):

```json
{
  "message": "Parametros de consulta invalidos."
}
```

### `GET /distribuicao?group_by=genero&ano=2022&uf=SP`

Resposta `200`:

```json
{
  "group_by": "genero",
  "items": [
    { "label": "MASCULINO", "value": 1200, "percentage": 62.37 },
    { "label": "FEMININO", "value": 724, "percentage": 37.63 }
  ]
}
```

Erro `400`:

```json
{
  "message": "group_by invalido ou coluna ausente no dataset"
}
```

### `GET /resultado-municipios?ano=2022&cargo=Presidente&uf=SP&turno=2&top_n=3`

Quem liderou a votacao do cargo em cada municipio da UF (base do mapa coropletico do site).

- `uf` e `cargo` obrigatorios; `ano` (ou `year`) obrigatorio. `turno` (1-2) e `top_n` (1-10, padrao 3) opcionais.
- Sem `turno`, cada municipio usa o **ultimo turno disputado nele** (`turno_referencia`); os votos nunca sao somados entre turnos.
- O lider e o mais votado no municipio (votos nominais validos, somados nas zonas), nao o eleito da disputa. Empate: menor numero do candidato; `margem_pp` e a diferenca percentual entre o 1o e o 2o (`null` com um unico candidato).
- `situacao` so vem para Prefeito/Vereador (a do Presidente e nacional): `null` nos demais.
- Cargos: Presidente, Governador, Senador, Prefeito, Vereador, Deputado Federal/Estadual/Distrital. Governador, Senador e Deputados leem `candidate_zone_votes` (2018 em diante).
- Sem dados para a combinacao: `404` (nao fica em cache). Cargo invalido ou ano ausente: `400`.

### `GET /resultado-ufs?ano=2022&cargo=Presidente&turno=2&top_n=3`

Quem liderou a votacao em cada UF (nivel Brasil do mapa). So Presidente, Governador e Senador.

- `ano` (ou `year`) e `cargo` obrigatorios; `turno` (1-2) e `top_n` (1-10, padrao 3) opcionais. Sem `turno`, cada UF usa o ultimo turno com votos.
- Mesmo formato do `resultado-municipios` (lider, `margem_pp`, `candidatos`), com `uf` no lugar do municipio. Presidente inclui `ZZ` (voto no exterior).
- Sem dados: `404` (nao fica em cache). Cargo fora da lista ou ano ausente: `400`.
- Atencao: Governador de 2010 e 2014 tem votos absolutos aproximadamente em dobro no `analytics` curado (SP 2014: Alckmin 24,46 mi; o TSE registra cerca de 12,2 mi). Os percentuais e o lider nao mudam; os totais sim.

### `GET /ocupacao-genero?ano=2022&uf=SP`

Resposta `200`:

```json
{
  "items": [
    { "ocupacao": "EMPRESARIO", "masculino": 21000, "feminino": 8300 },
    { "ocupacao": "SERVIDOR PUBLICO MUNICIPAL", "masculino": 14000, "feminino": 15600 }
  ]
}
```

### `GET /idade?ano=2022&uf=SP&cargo=Deputado%20Estadual`

Resposta `200`:

```json
{
  "media": 47.21,
  "mediana": 47.0,
  "minimo": 21.0,
  "maximo": 82.0,
  "desvio_padrao": 11.08,
  "bins": [
    { "label": "18-29", "value": 120, "percentage": 6.24 },
    { "label": "30-39", "value": 430, "percentage": 22.35 },
    { "label": "40-49", "value": 610, "percentage": 31.7 },
    { "label": "50-59", "value": 470, "percentage": 24.43 },
    { "label": "60-69", "value": 240, "percentage": 12.47 },
    { "label": "70+", "value": 54, "percentage": 2.81 }
  ]
}
```

### `GET /vagas-oficiais?ano=2024&uf=SP&group_by=cargo`

Query params:
- `group_by` (default `cargo`): `cargo`, `uf`, `municipio`
- `ano` (opcional)
- `uf` (opcional, 2 chars)
- `cargo` (opcional)
- `municipio` (opcional)

Resposta `200`:

```json
{
  "group_by": "cargo",
  "total_vagas_oficiais": 4865,
  "items": [
    { "ano": 2024, "uf": "SP", "municipio": null, "cargo": "Vereador", "vagas_oficiais": 4243 },
    { "ano": 2024, "uf": "SP", "municipio": null, "cargo": "Prefeito", "vagas_oficiais": 622 }
  ]
}
```

`vagas_oficiais` vem de `QT_VAGAS` (arquivos `consulta_vagas` do TSE, disponiveis de 2018 em diante e em 2026). Onde
nao ha numero oficial (2002 a 2016, ou uma partição ainda sem a coluna), vale o numero de **eleitos distintos** da
disputa, e `1` nos cargos de vaga unica (Presidente, Governador, Prefeito e vices), mesmo sem eleito registrado
(eleicao anulada). O numero oficial, quando existe, sempre prevalece.

O TSE rotula o eleito por media como `MÉDIA` em 2002, 2006 e 2010 (e `ELEITO POR MÉDIA` depois). Ambos contam como
eleito; sem isso a Camara de 2010 aparecia com 446 de 513 cadeiras.

Erro `400`:

```json
{
  "message": "group_by invalido, coluna ausente no dataset ou combinacao sem vagas oficiais (ex.: group_by=municipio para cargo nao municipal)."
}
```

## 7) Ajustes importantes para Mobile iOS

- Retornar JSON enxuto (sem HTML de gráfico).
- Contratos estáveis e tipados para `Codable`.
- Filtros por `ano`, `uf`, `cargo` no backend.
- Limite de payload com `top_n` (máximo 100).
- Endpoint de saúde para observabilidade no app.

## 8) OpenAPI versionado

Arquivo versionado do contrato:
- `docs/openapi.v1.json`

Regenerar apos mudancas de endpoint/schema:

```bash
./.venv/bin/python scripts/export_openapi.py
```

## 9) CI automatizada (GitHub Actions)

Workflow: `.github/workflows/ci.yml`

Executa em todo `push` e `pull_request`:
- roda lint (`ruff check .`)
- instala dependencias
- roda `pytest -q`
- regenera `docs/openapi.v1.json` e falha se o arquivo versionado estiver desatualizado

Rodar localmente antes do push:

```bash
./.venv/bin/ruff check .
./.venv/bin/python -m pytest -q
```

Quando a pipeline falhar por contrato OpenAPI:

```bash
./.venv/bin/python scripts/export_openapi.py
git add docs/openapi.v1.json
git commit -m "chore: update openapi contract"
```

No GitHub: aba `Actions` > workflow `CI` > abrir o job `test-and-contract`.

## 10) Carga agendada e snapshots

Workflow agendado: `.github/workflows/data-refresh.yml`

O que ele faz:
- baixa fontes públicas configuradas via secret `TSE_SOURCES_JSON` (preferencial)
- fallback para `config/tse_sources.json` (se existir)
- roda normalizacao de `data/raw` para `data/curated`
- gera `manifest.json` de auditoria da carga
- publica snapshot em `data/releases/YYYYMMDD`
- publica `latest/*` e `snapshots/YYYYMMDD/*` no Cloudflare R2 (quando secrets R2 existem)
- sobe artifacts da execucao no GitHub Actions

Agendamento semanal:
- cron atual: `0 9 * * 1` (toda segunda-feira, 09:00 UTC)
- para runs agendados, `publish_to_r2` fica ativo automaticamente
- anos padrão de normalização: `2000 2002 2004 2006 2008 2010 2012 2014 2016 2018 2020 2022 2024 2026`

Configuração de fontes remotas:
- em `Settings > Secrets and variables > Actions > Secrets`, crie `TSE_SOURCES_JSON`
- valor do secret: JSON no mesmo formato do arquivo de exemplo
- copie `config/tse_sources.example.json` para `config/tse_sources.json`
- preencha URLs públicas reais do TSE e paths de destino em `data/raw`
- `config/tse_sources.json` é fallback local (ignorado no git), útil para execução local

Execução manual com multi-ano customizado:
- `Actions` > `Data Refresh` > `Run workflow`
- `normalize_years`: ex. `2000 2002 2004 2006 2008 2010 2012 2014 2016 2018 2020 2022 2024 2026`
- `publish_to_r2`: `true`
- `keep_snapshots`: ex. `7`

### 10.1) Cloudflare R2 (baixo custo, limite inicial 10 GB)

1. Criar bucket no R2:
- Cloudflare Dashboard > `R2 Object Storage` > `Create bucket`
- nome sugerido: `tse-curated`
- região: automática (padrão)

2. Criar chave S3 API para R2:
- R2 > `Manage R2 API tokens` > `Create API token`
- permissão mínima: `Object Read & Write` no bucket `tse-curated`
- salve `Access Key ID` e `Secret Access Key`

3. Coletar o `Account ID`:
- Cloudflare Dashboard > coluna lateral (conta) > `Account ID`

4. Configurar secrets no GitHub:
- GitHub > repo > `Settings` > `Secrets and variables` > `Actions`
- em `Repository secrets`, criar:
  - `R2_ACCOUNT_ID`
  - `R2_ACCESS_KEY_ID`
  - `R2_SECRET_ACCESS_KEY`
  - `R2_BUCKET` (ex.: `tse-curated`)

5. Rodar upload no workflow:
- `Actions` > `Data Refresh` > `Run workflow`
- inputs:
  - `publish_to_r2`: `true`
  - `keep_snapshots`: `7` (ou menos para economizar espaço)

6. Estratégia para ficar no limite de 10 GB:
- mantenha apenas:
  - `latest/analytics.csv` (ou `analytics.parquet`)
  - `latest/manifest.json`
  - `latest/quality_report.json`
  - poucos diretórios em `snapshots/` (ex.: últimos 7)
- prefira Parquet quando possível para reduzir tamanho:
  - `pip install pyarrow`
  - gerar `data/curated/analytics.parquet`
- não publique `data/raw` completo no R2 nesse estágio

Teste local opcional de upload para R2:

```bash
python3 scripts/upload_to_r2.py \
  --account-id "$R2_ACCOUNT_ID" \
  --access-key-id "$R2_ACCESS_KEY_ID" \
  --secret-access-key "$R2_SECRET_ACCESS_KEY" \
  --bucket "$R2_BUCKET" \
  --source-dir data/curated \
  --releases-dir data/releases \
  --keep-snapshots 7
```

Execucao manual:
- GitHub > `Actions` > `Data Refresh` > `Run workflow`

### 10.2) Publicação incremental de 2026

Para evitar reconstruir todos os anos no runner, o workflow aceita o input
`incremental_year`. Para publicar a partição de 2026:

1. Atualize o secret `TSE_SOURCES_JSON` com o JSON local de
   `config/tse_sources.json` (esse arquivo é ignorado pelo git e não contém
   credenciais).
2. Em `Actions > Data Refresh > Run workflow`, informe
   `incremental_year=2026`, `publish_to_r2=true` e o número de snapshots desejado.
3. O job baixa `latest/analytics.parquet` e
   `latest/candidate_history.parquet` do R2, baixa somente as fontes de 2026,
   normaliza em chunks e substitui apenas a partição 2026 com
   `merge_curated_year.py`.
4. Após o job terminar, reinicie o serviço no Easypanel para que o bootstrap
   baixe o novo Parquet. Verifique `/health`, `/v1/analytics/filtros` e
   `/v1/analytics/overview?ano=2026&cargo=Presidente&turno=1`.

O endpoint `GET /v1/resultados` é um adaptador isolado dos JSONs públicos do
TSE. Sua estrutura e exemplos reais estão documentados em
`docs/live-results-tse.md`; ele usa cache de no máximo 10 segundos e não usa
stale-if-error.

Validacao go/no-go local:

```bash
python3 scripts/go_no_go.py \
  --analytics data/curated/analytics.csv \
  --quality-report data/curated/quality_report.json \
  --manifest data/curated/manifest.json \
  --require-release \
  --max-duplicate-rows 0 \
  --max-negative-votes 0 \
  --max-required-null-rate 0.02
```

Criterios criticos (NO-GO se falhar):
- arquivos curated obrigatorios ausentes
- colunas obrigatorias faltantes
- duplicidade/votos negativos acima do limite
- taxa de nulos acima do limite por coluna obrigatoria
- manifest sem hash/output/fontes

## 11) Deploy (staging/producao)

Arquivos:
- `Dockerfile`
- `docker-compose.yml`

Subir local/staging:

```bash
docker compose up -d --build
```

Validar:

```bash
curl -s http://localhost:8000/health
curl -s http://localhost:8000/metrics
```

Smoke test de cliente (local/staging):

```bash
python3 scripts/smoke_test_api.py --base-url http://localhost:8000
```

Exemplo para staging:

```bash
python3 scripts/smoke_test_api.py --base-url https://seu-staging.exemplo.com
```

Smoke test via GitHub Actions:
- workflow: `.github/workflows/staging-smoke.yml`
- execucao: `Actions` > `Staging Smoke` > `Run workflow`
- preencher `base_url` com a URL de staging
- o job falha automaticamente se algum endpoint crítico falhar

### 11.1) Producao no EasyPanel

Fluxo recomendado para a VPS Hostinger com EasyPanel:

- serviço `App` apontando para o repo GitHub
- build via `Dockerfile`
- domínio público `https://apitse.safeartlabs.com`
- bootstrap de dados pelo Cloudflare R2
- SSL gerenciado pelo EasyPanel/Traefik

Variáveis mínimas de produção no EasyPanel:

```env
ANALYTICS_DATA_PATH=data/curated/analytics.parquet
ANALYTICS_ENCODING=utf-8
ANALYTICS_ENGINE=duckdb
ANALYTICS_SEPARATOR=,
APP_NAME=MeuCandidato Analytics API
APP_VERSION=1.0.0
DEFAULT_TOP_N=20
DUCKDB_CREATE_INDEXES=false
DUCKDB_DATABASE_PATH=/tmp/meucandidato_analytics.duckdb
DUCKDB_MATERIALIZE_TABLE=false
DUCKDB_MEMORY_LIMIT_MB=2048
DUCKDB_THREADS=4
GUNICORN_TIMEOUT=120
GUNICORN_WORKERS=1
MAX_TOP_N=100
PREFER_PARQUET_IF_AVAILABLE=true
R2_ACCOUNT_ID=<cloudflare_account_id>
R2_ACCESS_KEY_ID=<r2_access_key_id>
R2_BUCKET=tse-curated
R2_CONNECT_TIMEOUT_SECONDS=5
R2_ENDPOINT=https://<cloudflare_account_id>.r2.cloudflarestorage.com
R2_OBJECT_KEY_CSV=latest/analytics.csv
R2_OBJECT_KEY_PARQUET=latest/analytics.parquet
R2_READ_TIMEOUT_SECONDS=30
R2_REGION_NAME=auto
R2_SECRET_ACCESS_KEY=<r2_secret_access_key>
RATE_LIMIT_ENABLED=true
RATE_LIMIT_MAX_REQUESTS_PER_IP=120
RATE_LIMIT_WINDOW_SECONDS=60
```

Checklist de smoke test após cada deploy:

1. `GET /health` deve retornar `status=ok` e `data_loaded=true`.
2. `GET /v1/analytics/filtros` deve retornar listas não vazias.
3. `GET /v1/analytics/overview?ano=<ano>` deve responder `200`.
4. `GET /v1/analytics/candidatos?query=ca&page=1&page_size=5` deve responder com `items` e `total`.
5. `GET /v1/analytics/distribuicao?group_by=genero&ano=<ano>` deve responder `200`.

Deploy via GitHub Actions em produção:

- workflow: `.github/workflows/deploy.yml`
- secret recomendado: `PROD_BASE_URL` com `https://apitse.safeartlabs.com`
- o EasyPanel faz auto deploy a partir do GitHub
- o workflow aguarda o rollout e executa `scripts/smoke_test_api.py`

Variáveis recomendadas para bootstrap de dados via R2:
- `R2_ACCOUNT_ID`
- `R2_ACCESS_KEY_ID`
- `R2_SECRET_ACCESS_KEY`
- `R2_BUCKET` (`tse-curated`)
- `R2_OBJECT_KEY_CSV` (`latest/analytics.csv`)
- `R2_OBJECT_KEY_PARQUET` (`latest/analytics.parquet`)

## 12) Estrutura final do projeto

```text
API-MeuCandidato/
  .github/workflows/
    ci.yml
    data-refresh.yml
    staging-smoke.yml
  app/
    main.py
    config.py
    schemas.py
    services/
      analytics_service.py
      duckdb_analytics_service.py
  scripts/
    normalize.py
    convert_csv_to_parquet.py
    export_openapi.py
    publish_snapshot.py
    upload_to_r2.py
    smoke_test_api.py
  data/
    curated/
      .gitkeep
    raw/
      .gitkeep
    releases/
  docs/
    openapi.v1.json
  Dockerfile
  docker-compose.yml
  .dockerignore
  .env.example
  .gitignore
  requirements.txt
  README.md
```

## 13) Próximas Prioridades (Backlog Prioritário)

### Prioridade 1 — Dados por Zona Eleitoral e Local de Votação
- **Escopo de cargos:** Atingir granularidade no nível de **zonas eleitorais** para todos os candidatos:
  - Prefeito e Vereador
  - Presidente e Governador
  - Deputado Federal, Deputado Estadual (e Distrital) e Senador
- **Identificação do local:** Mapear e incluir em cada zona eleitoral o **nome do local onde ela está localizada ou a localidade/região que ela representa**.
- **Recorte temporal:** Cobrir pelo menos os **últimos 5 anos/ciclos de eleição até a última (2026)** (ex.: 2018, 2020, 2022, 2024 e 2026).

#### Diagnóstico (2026-11-21) — o que já existe e o que falta
- **Já existe:** rota `GET /v1/candidates/{id}/vote-distribution?level=zona` (itens com `zone_id`, `zone_name="Zona N"`, `municipio`, `uf`, `cd_municipio`, `cd_municipio_ibge`); `electorate_profile.parquet` com eleitorado por (ano, UF, município, zona), cobrindo 2000–2026 (~6.100–6.300 zonas por ano); CSVs brutos `votacao_candidato_munzona_<ano>` com `NR_ZONA` para todos os cargos em 2018–2026.
- **Lacuna 1 — votos por zona de Deputado Federal/Estadual/Distrital, Governador e Senador:** em `analytics.parquet` (2018, 2022, 2026) esses cargos estão compactados (1 linha por candidato/turno, `NR_ZONA` nulo — `COMPACT_CARGOS` em `scripts/merge_curated_year.py`), então `level=zona` volta vazio. Só Presidente (2018/2022/2026), Prefeito e Vereador (2020/2024) têm zona. Snapshots antigos (`analytics.pre-2026.parquet`) tinham zona, mas com ~3,7 mi linhas só de Dep. Federal 2022.
- **Lacuna 2 — nome do local:** `zone_name` é só `"Zona N"`; nenhum dado de local (zona → município/bairro/escola) é carregado. Item #6/#25 do doc do app (locais de votação e rota da zona) segue sem implementação.
- **Plano sugerido:** (a) tabela separada `candidate_zone_votes.parquet` (ano, turno, cargo, UF, cd_municipio, zona, SQ_CANDIDATO, votos) gerada a partir dos munzona brutos, sem inflar contagens do `analytics.parquet`; (b) tabela `zone_locations.parquet` (ano, UF, cd_municipio, zona → município(s) atendido(s), sede/cartório e, se disponível, locais de votação com nome, endereço, bairro e lat/long) a partir do dataset TSE "eleitorado por local de votação" (a confirmar disponibilidade 2018/2026) e/ou cadastro de zonas do TSE; (c) adaptar `level=zona` e `zone_name` para usar essas tabelas.

#### Andamento — `candidate_zone_votes.parquet` (2026-11-21) ✅ gerada localmente
- Script: `scripts/build_candidate_zone_votes.py --years 2018 2020 2022 2024 2026` (testes em `tests/test_build_candidate_zone_votes.py`). Gera 1 parquet por ano em `data/curated/.zone_votes_parts/` e junta com DuckDB; `--reuse-parts` retoma, `--merge` refaz só alguns anos. ~1 h de execução, 30 MB de saída, ~27,7 mi de linhas.
- Colunas: `ano, turno, uf, cd_municipio, nm_municipio, nr_zona, cd_cargo, ds_cargo, sq_candidato, nr_candidato, nm_urna_candidato, sg_partido, votos` (votos = `QT_VOTOS_NOMINAIS_VALIDOS`). Chave única: `(ano, turno, uf, cd_municipio, nr_zona, cd_cargo, sq_candidato)`.
- Validação: soma de votos por ano/cargo é **idêntica** à do `analytics.parquet` em todos os 22 pares ano×cargo (diferença 0); sem chaves duplicadas nem nulos.
- Zonas por cargo/ano (UF+município+zona): ~6.060–6.110 para Deputados, Governador e Senador; 6.240–6.292 para Presidente (inclui exterior); ~6.060–6.080 para Prefeito/Vereador. Deputado Distrital: 19 zonas (DF).
- **Pendente:** adicionar o arquivo a `upload_to_r2.py`/`publish_snapshot.py`/`data-refresh.yml` e a `Settings` (`r2_object_key_...`); gerar a tabela de locais (`zone_locations`).

#### Andamento — Integração de `level=zona` com `candidate_zone_votes.parquet` (2026-11-21) ✅ implementado
- `DuckDBAnalyticsService` (`app/services/analytics/duckdb_service.py`) e `AnalyticsService` (`app/services/analytics/pandas_service.py`) agora carregam `candidate_zone_votes.parquet` automaticamente quando presente ao lado do `analytics.parquet`.
- `candidate_vote_distribution(..., level="zona")` passa a usar `candidate_zone_votes.parquet` para cargos compactados (`Deputado Federal`, `Deputado Estadual`, `Deputado Distrital`, `Governador`, `Senador`), mantendo suporte a busca por `SQ_CANDIDATO`, `NR_CANDIDATO` ou nome civil (`NM_CANDIDATO`) e filtro por município (`municipality`/`municipio`), além de paridade de campos (`zone_id`, `zone_name`, `municipio`, `uf`, `cd_municipio`, `cd_municipio_ibge`).
- `app/main.py` inclui `candidate_zone_votes.parquet` no `file_content_version(...)` para invalidar o cache na troca de snapshot.

### Prioridade 2 — Correção do Vínculo de Fotos nos Anos Antigos
- **Problema identificado:** Em eleições mais antigas, as fotos estão trocadas/desalinhadas — exibe-se o nome de um candidato com a foto de outro (provavelmente relacionado à colisão de `SQ_CANDIDATO` entre UFs/municípios ou chave de indexação das fotos).
- **Anos já confirmados com erro:** `2000` e `2002`.
- **Ação necessária:** Auditar, testar e corrigir o mapeamento de fotos nos anos `2000` e `2002`, além de validar todos os demais anos antigos (ex.: `2004`, `2006`, `2008`, `2010`, `2012`, `2014`, `2016`).

