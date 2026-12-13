# Metro Weather Pipeline

An end-to-end Data Engineering project designed to collect, process, validate, and analyze historical and daily weather data from major cities around the world.

The project demonstrates a modern data engineering workflow using Python, Apache Airflow, Apache Spark, PostgreSQL, Docker, and later Power BI.

## Project Overview

Metro Weather Pipeline firstly collects yearly weather observations for 57 major cities worldwide using the [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) every 2 hours to accompany API requests limit's untill all years are collected.

The pipeline is designed to process approximately 26 years of historical weather data and later to continuously ingest new observations.

The main objectives are:
- Build an automated and reproducible ETL pipeline.
- Process historical and incremental datasets.
- Implement a Medallion Architecture (Bronze, Silver, Gold).
- Practice distributed data processing with Apache Spark.
- Implement data quality checks and deduplication.
- Track ingestion and transformation progress.
- Prepare analytical datasets for reporting and visualization.

## Architecture

```text
                 Open-Meteo API
                       |
                       v
                 Python Ingestion
                       |
                       v
                    Landing
                 Raw JSON (GZIP)
                       |
                       v
                 Bronze Layer
                PyArrow / Parquet
                       |
                       v
                 Silver Layer
                 PySpark / Parquet
                       |
                       v
                  Gold Layer
                       |
                       v
                  Power BI
```

**Orchestration and control:**
- Apache Airflow orchestrates ingestion and transformation workflows.
- PostgreSQL stores pipeline metadata and processing statuses.
- Docker Compose manages the application environment.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Data ingestion and pipeline logic |
| Open-Meteo API | Historical weather data source |
| Requests | API communication |
| Apache Spark (PySpark) | Distributed data processing |
| Parquet | Columnar data storage |
| Apache Airflow | Workflow orchestration |
| PostgreSQL | Control tables and analytical storage |
| Docker | Containerization |
| Power BI | Data visualization |
| Git | Version control |

## Data Source

The project uses the Open-Meteo Historical Weather API.

**API endpoint:**
`https://archive-api.open-meteo.com/v1/archive`

**Weather model:** ERA5

**Geographical coverage:** 57 major cities across different continents.

**Weather variables:**
- `temperature_2m` – Air temperature at 2 meters.
- `relative_humidity_2m` – Relative humidity at 2 meters.
- `precipitation` – Total precipitation.
- `wind_speed_10m` – Wind speed at 10 meters.

**Data granularity:** Every 2 hours

**Timezone:** UTC tz="Europe/Warsaw"

**Historical period:** 2001–2026.

## Medallion Architecture

### 1. Landing Layer

Stores raw API responses before transformation.

- Original JSON responses.
- GZIP compression.
- Data organized by ingestion period.
- Preserves the original source payload for potential reprocessing.

Example:

request for a year:
```text
data/
└── open_meteo/
    └── historical/
        └── year=2025/
            └── response.json.gz
```

request for a month:
```text
data/
└── open_meteo/
    └── historical/
        └── year=2025/
            └── month=1/
                └── response.json.gz
```

request for a day:
```text
data/
└── open_meteo/
    └── historical/
        └── year=2025/
            └── month=1/
                └── day=1/
                    └── response.json.gz
```

### 2. Bronze Layer

Stores ingested data in Parquet format.

**Responsibilities:**
- Parse raw API responses.
- Match API responses to the corresponding cities (geographical latitude and longitude returned by API may vary).
- Convert bi-hourly observations into individual records.
- Add metadata such as `city_id`, `source`, `model`, `batch_id`, and `ingested_at`.
- Preserve ingestion batch information and inform if it's ready for transformations.

Example:

```text
data/bronze/
└── initial_load/
    └── year=2025/
        └── weather.parquet
```

### 3. Silver Layer

Stores validated, standardized, and deduplicated weather data.

**Technology:** PySpark

**Responsibilities:**
- Schema validation and normalization.
- Data type standardization.
- Deduplication.
- Derivation of `year` and `month` columns.
- Incremental processing of new Bronze batches.
- Updating affected partitions.

The Silver dataset is stored in Parquet format and partitioned by year and month.

Example:

```text
data/silver/
└── fact/
    ├── year=2025/
    │   ├── month=1/
    │   ├── month=2/
    │   └── month=3/
    └── year=2026/
        └── month=1/
```

### 4. Gold Layer (In Works)

The Gold layer provides analytical datasets optimized for reporting and business analysis.

**Planned responsibilities:**
- Daily weather aggregations.
- Monthly and yearly weather statistics.
- City-level comparisons.
- Temperature and precipitation trends.
- Analytical models built with dbt.
- Data preparation for Power BI dashboards.

## Data Ingestion Strategy

The pipeline supports three ingestion phases:

**Initial Load**
- Historical data ingestion for 1996–2025.
- Processing data in manageable batches.
- Storing raw API responses in Landing and structured data in Bronze.

**Historical Backfill**
- Processing available 2026 data.
- Filling missing historical ranges.
- Handling incomplete or failed ingestion batches.

**Daily Ingestion**
- Periodic checks for new available observations.
- Fetching missing data ranges.
- Supporting retries and reprocessing.

## Data Processing and Incremental Updates

Apache Spark processes multiple Bronze Parquet files as a unified DataFrame.

The Silver transformation process includes:
1. Reading eligible Bronze batches.
2. Validating and normalizing the schema.
3. Deriving year and month from timestamps.
4. Combining new data with existing Silver partitions.
5. Deduplicating records using the business key.
6. Replacing affected partitions.

The logical deduplication key is:

```text
city_id + timestamp_utc + model
```

When duplicate observations are found, the latest ingestion timestamp is retained
(using window over() insted of drop_duplicates()).

## Pipeline Monitoring and Control

PostgreSQL is used to maintain a control table that tracks ingestion and Silver transformation progress.

Example metadata:

| Column | Type | Description |
|---|---|---|
| `batch_id` | BIGINT | (Primary Key)Unique ingestion batch identifier |
| `data_source` | NVARCHAR (50) | Data source name |
| `start_date` | DATE | Batch start date |
| `end_date` | DATE | Batch end date |
| `ingestion_status` | NVARCHAR (20) | Ingestion processing status |
| `silver_status` | NVARCHAR (20) | Silver transformation status |
| `source_path` | TEXT | Location of Source data |
| `bronze_path` | TEXT | Location of Bronze data |
| `created_at` | TIMESTAMP(tz="Europe/Warsaw) | Batch registration timestamp |
| `ingested_at` | TIMESTAMP(tz="Europe/Warsaw) | Ingestion completion timestamp |
| `processed_at` | TIMESTAMP(tz="Europe/Warsaw) | Silver processing completion timestamp |
| `is_active` | BOOLEAN | Is record active (for future deactivation of merged small daily files) |

This approach enables:
- Tracking processed and pending batches.
- Retrying failed operations.
- Separating ingestion failures from transformation failures.
- Avoiding unnecessary API requests (checking lacking data).
- Supporting incremental processing.

## Project Structure

```text
weather-pipeline/
│
├── app/
│   └── tests/
│   └── src/
│       └── weather_pipeline/
│           |── files_config/
│           ├── ingestion/
│           ├── storage/
│           ├── transformations/
│           └── utility/
│
├── files_config/
│   └── Cities.csv
│
├── data/
│   ├── open_meteo/
│   ├── bronze/
│   └── silver/
│
├── airflow/
│   |── config/
│   |── dags/
│   |── logs/
│   └── plugins/
│
├── postgres/
│   └── init/
│
├── .env.example
├── .gitignore
├── docker-compose.yml
├── Dockerfile
├── pyproject.toml
├── requirements.txt
└── tips
```

## Getting Started

### Prerequisites

- Docker
- Docker Compose
- Git

### 1. Clone the repository

```bash
git clone <repository-url>
cd weather-pipeline
```

### 2. Configure environment variables

Create your local environment file:

```bash
cp .env.example .env
```

Configure the required database credentials and connection settings.

### 3. Start the environment

```bash
docker compose up -d --build
```

### 4. Initialize the pipeline

After the containers are running:
- Verify PostgreSQL connectivity.
- Check the control table.
- Verify Airflow availability.
- Trigger the ingestion DAG.


## Data Quality

The pipeline is designed to include the following validation rules:

- Required columns must be present.
- Data types must match the expected schema.
- Timestamps must be valid and expressed in UTC.
- City identifiers must map to configured cities (no duplicates).
- Duplicate observations must be removed.
- Missing or invalid weather measurements must be handled consistently.

## Future Improvements

- [ ] Complete historical ingestion for all cities.
- [ ] Implement automated daily ingestion.
- [ ] Complete incremental Bronze-to-Silver processing and change between historical and present api mode.
- [ ] Implement robust schema evolution handling.
- [ ] Add automated data quality tests.
- [ ] Implement partition-level processing control.
- [ ] Complete Gold analytical models.
- [ ] Develop Power BI dashboards.
- [ ] Add pipeline logging and monitoring.

## Learning Objectives

This project is intended as a practical demonstration of Data Engineering concepts:

- ETL and ELT pipeline design.
- Batch ingestion and incremental processing.
- Medallion Architecture.
- Distributed processing with Apache Spark.
- Columnar storage and Parquet partitioning.
- Workflow orchestration with Airflow.
- Relational database design.
- Data quality and schema management.
- Containerized application development.
- Analytical data modeling.

## Info
This project is intended for educational purposes.

Weather data is provided by [Open-Meteo](https://open-meteo.com/). Refer to its documentation and applicable data licensing terms for attribution and usage requirements.
