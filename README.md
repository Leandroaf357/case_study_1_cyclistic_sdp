# Case Study 1 — Cyclistic Bike-Share Lakehouse Pipeline (Databricks SDP)

Pipeline de Engenharia de Dados ponta a ponta construído no **Databricks** (**Serverless**, **Unity Catalog**, **Lakeflow / Spark Declarative Pipelines** e **Auto Loader**) para processar os **37 arquivos CSV mensais** do estudo de caso Cyclistic / Divvy. O projeto implementa a **Arquitetura Medallion** (Bronze, Silver com Quarentena e Expectations, e Gold), garantindo reconciliação zero-perda, observabilidade via *Event Log* e camada analítica pronta para consumo no **Power BI Desktop**.

---

## Arquitetura do Pipeline

O pipeline orquestra **7 datasets** conectados em grafo declarativo:

![Grafo do Pipeline Cyclistic SDP](assets/pipeline_graph.png)

1. **Bronze (`case_study_1.01_bronze.trips_bronze`)**
   * Ingestão incremental via Auto Loader (`cloudFiles`, formato CSV, `recursiveFileLookup = true`, `pathGlobFilter = "*.csv"`) a partir do Volume `/Volumes/case_study_1/00_landing/raw_files`.
   * Schema explícito com captura de anomalias em `_rescued_data` e metadados de linhagem (`source_file_name`, `source_file_path`, `ingestion_timestamp`).
2. **Silver (`case_study_1.02_silver.trips_silver`)**
   * Tipagem de timestamps, normalização de categorias (`member_casual`, `rideable_type`), cálculo de duração e distância via fórmula de Haversine (`distance_km`) e flags analíticas (`is_weekend`, `is_short_ride`, `is_round_trip`).
   * Otimização com **Liquid Clustering** (`member_casual`, `started_date`) e **8 regras de qualidade** (`@dp.expect_all_or_drop` para regras críticas e `@dp.expect_all` para monitoramento).
3. **Quarentena (`case_study_1.02_silver.trips_quarantine`)**
   * Fluxo paralelo que isola os registros reprovados nas regras críticas da Silver com motivo explícito (`quarantine_reason`) e carimbo de auditoria (`quarantined_at`), eliminando perda silenciosa de dados.
4. **Gold (`case_study_1.03_gold.*`)**
   * `gold_daily_kpis`: KPIs diários (total de viagens, duração média e mediana, distância média, viagens curtas e de ida e volta) por perfil e fim de semana.
   * `gold_hourly_weekday_pattern`: Distribuição de viagens por ano, perfil, dia da semana e hora do dia.
   * `gold_bike_type_performance`: Evolução mensal por tipo de bicicleta (`rideable_type`) e perfil (`member_casual`).
   * `gold_top_stations_geo`: Ranking de estações de origem com coordenadas médias (`lat`, `lng`) para análise geoespacial.

---

## Resultados da Execução e Governança

* **Arquivos ingeridos:** `37 / 37` arquivos CSV mensais (`0` linhas em `_rescued_data`)
* **Reconciliação de volumetria (Zero Perda):**
  * `01_bronze.trips_bronze`: `15.819.921` linhas
  * `02_silver.trips_silver`: `15.794.582` linhas
  * `02_silver.trips_quarantine`: `25.339` linhas
  * **Diferença (`Bronze - Silver - Quarantine`):** `0`
* **Distribuição da Quarentena (`25.339` registros):**
  * `OUTLIER_OVER_24H`: `13.108` registros (`51,73%`)
  * `NON_POSITIVE_DURATION`: `12.231` registros (`48,27%`)
* **Qualidade no Event Log:** `100%` de aprovação em `valid_ride_id`, `valid_timestamps`, `valid_member_type`, `valid_bike_type` e `no_rescued_data`; acima de `99,89%` em `positive_duration`, `reasonable_duration_24h` e `has_end_coordinates`.
* **Comparativo Executivo (`member` vs. `casual`):**
  * `member`: `9.198.258` viagens | duração média de `13,24` min | distância média de `2,062` km | `370.424` viagens de ida e volta
  * `casual`: `6.596.324` viagens | duração média de `23,98` min | distância média de `2,060` km | `662.679` viagens de ida e volta

---

## Estrutura do Repositório

```text
case_study_1_cyclistic_sdp/
├── assets/
│   └── pipeline_graph.png
├── config/
│   └── pipeline_config.yaml
├── governance/
│   ├── 01_validate_37_files.py
│   ├── 02_event_log_quality.py
│   └── 03_validate_gold_tables.py
├── pipeline/
│   ├── 01_bronze_trips.py
│   ├── 02_silver_trips.py
│   ├── 02b_quarantine_trips.py
│   └── 03_gold_analytics.py
├── regras/
│   └── 00_setup/
│       └── 00_setup_unity_catalog.sql
├── .gitignore
└── README.md
```

---

## Como Executar e Validar

1. **Setup do Unity Catalog:** Execute `regras/00_setup/00_setup_unity_catalog` para criar o catálogo `case_study_1`, os schemas (`00_landing`, `01_bronze`, `02_silver`, `03_gold`) e o Volume `raw_files`.
2. **Dados de entrada:** Extraia os 37 arquivos CSV mensais do dataset Cyclistic em `/Volumes/case_study_1/00_landing/raw_files`.
3. **Pipeline SDP:** Configure o pipeline apontando **Source code** para a pasta `pipeline/`, catálogo padrão `case_study_1`, schema padrão `01_bronze` e publicação do *Event Log* em `case_study_1.01_bronze.pipeline_event_log`.
4. **Execução:** Rode um **Dry run** para validar o grafo e execute o pipeline completo (**Run pipeline**).
5. **Auditoria:** Execute os notebooks em `governance/` na ordem (`01_validate_37_files`, `02_event_log_quality` e `03_validate_gold_tables`) para validar arquivos ingeridos, reconciliação zero-perda, métricas de *Expectations* e integridade das *Materialized Views* Gold.
6. **Camada de BI:** Conecte o Power BI Desktop ao catálogo `case_study_1`, schema `03_gold`, consumindo as quatro *Materialized Views*.
7. ![Pipeline Graph](assets/pipeline_graph.png)
