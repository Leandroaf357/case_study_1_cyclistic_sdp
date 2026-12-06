# Case Study 1 — Cyclistic Bike-Share Lakehouse Pipeline (Databricks SDP & Power BI)

Pipeline de Engenharia de Dados ponta a ponta construído no **Databricks** (**Serverless**, **Unity Catalog**, **Lakeflow / Spark Declarative Pipelines** e **Auto Loader**) para processar os **37 arquivos CSV mensais** do estudo de caso Cyclistic / Divvy. O projeto implementa a **Arquitetura Medallion** (Bronze, Silver com Quarentena e Expectations, e Gold), garantindo reconciliação zero-perda, observabilidade via *Event Log* e camada analítica consumida em um dashboard interativo no **Power BI Desktop** (com visuais customizados em HTML/CSS/SVG via DAX).

---

## 🏗️ Arquitetura do Pipeline

O pipeline orquestra **7 datasets** conectados em grafo declarativo:

![Grafo do Pipeline Cyclistic SDP](assets/pipeline_graph.png)

1. **Bronze (`case_study_1.01_bronze.trips_bronze`)**
   - Ingestão incremental via Auto Loader (`cloudFiles`, formato CSV, `recursiveFileLookup = true`, `pathGlobFilter = "*.csv"`) a partir do Volume `/Volumes/case_study_1/00_landing/raw_files`.
   - Schema explícito com captura de anomalias em `_rescued_data` e metadados de linhagem (`source_file_name`, `source_file_path`, `ingestion_timestamp`).
2. **Silver (`case_study_1.02_silver.trips_silver`)**
   - Tipagem de timestamps, normalização de categorias (`member_casual`, `rideable_type`), cálculo de duração e distância via fórmula de Haversine (`distance_km`) e flags analíticas (`is_weekend`, `is_short_ride`, `is_round_trip`).
   - Otimização com **Liquid Clustering** (`member_casual`, `started_date`) e **8 regras de qualidade** (`@dp.expect_all_or_drop` para regras críticas e `@dp.expect_all` para monitoramento).
3. **Quarentena (`case_study_1.02_silver.trips_quarantine`)**
   - Fluxo paralelo que isola os registros reprovados nas regras críticas da Silver com motivo explícito (`quarantine_reason`) e carimbo de auditoria (`quarantined_at`), eliminando perda silenciosa de dados.
4. **Gold (`case_study_1.03_gold.*`)**
   - `gold_daily_kpis`: KPIs diários (total de viagens, duração média e mediana, distância média, viagens curtas e de ida e volta) por perfil e fim de semana.
   - `gold_hourly_weekday_pattern`: Distribuição de viagens por ano, perfil, dia da semana e hora do dia.
   - `gold_bike_type_performance`: Evolução mensal por tipo de bicicleta (`rideable_type`) e perfil (`member_casual`).
   - `gold_top_stations_geo`: Ranking de estações de origem com coordenadas médias (`lat`, `lng`) para análise geoespacial.

---

## ✅ Resultados da Execução e Governança

- **Arquivos ingeridos:** `37 / 37` arquivos CSV mensais (`0` linhas em `_rescued_data`).
- **Qualidade no Event Log:** `100%` de aprovação em `valid_ride_id`, `valid_timestamps`, `valid_member_type`, `valid_bike_type` e `no_rescued_data`; acima de `99,89%` em `positive_duration`, `reasonable_duration_24h` e `has_end_coordinates`.

### Reconciliação de Volumetria (Zero Perda)

| Camada / Tabela | Registros | Detalhamento |
| :--- | :---: | :--- |
| `01_bronze.trips_bronze` | **15.819.921** | Total ingerido dos 37 arquivos CSV |
| `02_silver.trips_silver` | **15.794.582** | Registros válidos e prontos para análise |
| `02_silver.trips_quarantine` | **25.339** | `OUTLIER_OVER_24H`: 13.108 (51,73%) • `NON_POSITIVE_DURATION`: 12.231 (48,27%) |
| **Diferença (`Bronze - Silver - Quarantine`)** | **0** | Reconciliação exata sem perda silenciosa |

### Comparativo Executivo (`member` vs. `casual`)

| Perfil | Total de Viagens | Duração Média | Distância Média | Viagens Ida e Volta |
| :--- | :---: | :---: | :---: | :---: |
| **Member** | 9.198.258 | 13,24 min | 2,062 km | 370.424 |
| **Casual** | 6.596.324 | 23,98 min | 2,060 km | 662.679 |

---

## 📊 Dashboard Interativo (Power BI)

Camada analítica construída no **Power BI Desktop** (`.pbip`) conectada às *Materialized Views* da camada Gold, estruturada em **Star Schema** com visuais customizados em **HTML/CSS/SVG via DAX**.

### 🎥 Demonstração em Vídeo
<!-- Arraste o arquivo 00_demo_dashboard_cyclistic.mp4 aqui no editor do GitHub -->

### 1. Visão Executiva
Panorama geral dos 37 meses de operação, evolução mensal, volume por dia da semana, curva horária e comparativo de duração entre dias úteis e fins de semana.
![Visão Executiva](assets/01_dashboard_visao_executiva.png)

### 2. Comportamento e Duração
Análise detalhada de duração média, distância percorrida, taxa de viagens de ida e volta e evolução histórica por perfil (`Member` vs. `Casual`).
![Comportamento e Duração](assets/02_dashboard_comportamento_duracao.png)

### 3. Frota & Geografia
Distribuição do mix de bicicletas (`Classic`, `Electric` e `Docked`), ranking das estações mais movimentadas e mapa de calor geográfico das Top 80 estações em Chicago.
![Frota e Geografia](assets/03_dashboard_frota_geografia.jpg)

### 4. Padrões Temporais
Matriz de calor **Dia da Semana × Hora do Dia (0h–23h)** e curva horária comparando picos de deslocamento (*commute*) versus lazer.
![Padrões Temporais](assets/04_dashboard_padroes_temporais.png)

### 5. Modelagem de Dados (Star Schema — Camada Gold)
Integração das 4 *Materialized Views* Gold com dimensões analíticas (`dAno`, `dAnoMes`, `dCalendario` e `dPerfil`).
![Modelagem de Dados](assets/05_modelo_dados_star_schema.png)

---

## 📁 Estrutura do Repositório

```text
case_study_1_cyclistic_sdp/
├── assets/
│   ├── 01_dashboard_visao_executiva.png
│   ├── 02_dashboard_comportamento_duracao.png
│   ├── 03_dashboard_frota_geografia.jpg
│   ├── 04_dashboard_padroes_temporais.png
│   ├── 05_modelo_dados_star_schema.png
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
