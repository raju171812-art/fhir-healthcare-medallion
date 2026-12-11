# FHIR Healthcare Medallion Lakehouse

A Microsoft Fabric data engineering project that ingests FHIR R4 healthcare resources and organizes them into a Raw → Bronze → Silver → Gold medallion architecture.

## Project overview

The solution uses the public HAPI FHIR R4 endpoint and processes four resource types:

- Patient
- Encounter
- Observation
- Condition

The pipeline is orchestrated in Microsoft Fabric and uses Python/PySpark modules stored in the Lakehouse Files area.

## Architecture

```text
HAPI FHIR R4 API
      |
      v
Incremental ingestion and pagination
      |
      v
Raw JSON files (Files/raw/fhir)
      |
      v
Bronze Delta tables
      |
      v
Silver transformation and SCD Type 2 merge
      |
      v
Gold current-state Delta tables
```

The Gold build selects current records from the Silver tables (`is_current = true`) and writes them to Gold Delta tables. It does not currently build a dimensional fact/dimension model or SQL views.

## Technology

- Microsoft Fabric Lakehouse and notebook pipeline
- PySpark and Delta Lake
- FHIR R4 REST API
- SQL analytics endpoint
- GitHub for source control

## Configuration

The current pipeline configuration includes:

| Setting | Value |
|---|---|
| FHIR base URL | `https://hapi.fhir.org/baseR4` |
| Page size | 100 |
| Maximum pages per window | 25 |
| Request timeout | 60 seconds |
| Maximum retries | 5 |
| Default incremental window | 3 days |
| Resources | Patient, Encounter, Observation, Condition |
| Raw location | `Files/raw/fhir` |

Table prefixes:

- Bronze: `fhir_bronze_`
- Silver: `fhir_silver_`
- Gold: `fhir_gold_`
- Metadata: `fhir_meta_`

## Pipeline orchestration

The project uses a Microsoft Fabric Data Pipeline named `PL_FHIR_Medallion_Incremental` to orchestrate the end-to-end FHIR medallion workflow.

Pipeline execution sequence:

1. **Init metadata** – Initializes the control and metadata tables.
2. **For Each Resource** – Iterates through Patient, Encounter, Observation, and Condition.
3. **Ingest** – Fetches FHIR data from the HAPI FHIR R4 API and processes Raw and Bronze ingestion.
4. **Silver** – Applies transformations and SCD Type 2 processing for each resource.
5. **Build Gold** – Builds Gold current-state tables after all resource processing completes successfully.

The pipeline uses sequential resource processing and includes retry and timeout policies for notebook activities.

The exported pipeline definition is available at:

`pipelines/PL_FHIR_Medallion_Incremental.json`

**Execution status:** The notebooks and Fabric pipeline have been executed successfully in Microsoft Fabric.

## Python source modules

The implementation modules are maintained under `src/fhir_lakehouse/` in the Lakehouse code folder:

- `config.py` — configuration loading
- `fhir_client.py` — FHIR API access
- `fhir_xml.py` — FHIR XML handling
- `raw_store.py` — raw file storage
- `bronze.py` — Bronze processing
- `silver.py` — Silver transformations
- `scd2.py` — reusable Delta SCD Type 2 merge
- `gold.py` — Gold current-state table construction
- `meta.py` — metadata/control tables
- `runner.py` — pipeline execution orchestration

## Validation snapshot

The SQL analytics endpoint exposed these Bronze tables:

- `fhir_bronze_patient`
- `fhir_bronze_encounter`
- `fhir_bronze_observation`
- `fhir_bronze_condition`

Observed Bronze counts at the time of validation:

| Resource | Rows | Distinct resource IDs |
|---|---:|---:|
| Patient | 3,184 | 3,184 |
| Encounter | 457 | 457 |
| Observation | 4,621 | 4,621 |
| Condition | 781 | 781 |

These counts show that the inspected Bronze snapshot had one row per resource ID. They do **not** demonstrate multiple historical versions per resource. The SCD Type 2 code path is implemented, but historical version retention still requires a test with repeated resource IDs and changed business content.

## Repository structure

```text
.
├── README.md
├── config/
│   ├── pipeline_config.json
│   └── pipeline_config.xml.json
├── notebooks/
│   ├── 00_init_metadata.ipynb
│   ├── 01_ingest_raw_bronze.ipynb
│   ├── 02_transform_silver.ipynb
│   ├── 03_build_gold.ipynb
│   └── 04_validate_and_explore.ipynb
├── pipelines/
│   └── PL_FHIR_Medallion_Incremental.json
├── sql/
│   └── validation_queries.sql
├── src/
│   └── fhir_lakehouse/
└── docs/
    └── Screenshot 2026-12-11 084252.png
```

## Execution evidence

The notebooks and `PL_FHIR_Medallion_Incremental` pipeline were successfully executed in Microsoft Fabric.

[View the uploaded Fabric execution screenshot](docs/Screenshot%202026-12-11%20084252.png)

SQL validation queries are available in `sql/validation_queries.sql`.

## Setup and execution

1. Create or open a Microsoft Fabric workspace with a Lakehouse.
2. Place the project source under the Lakehouse Files code directory.
3. Set the configuration path and Lakehouse paths for the environment.
4. Run the metadata initialization notebook.
5. Run the incremental ingestion and Silver processing for each configured resource.
6. Run the Gold build after all resources complete.
7. Validate the resulting Delta tables using the Lakehouse SQL analytics endpoint.

## Notes

- Do not commit credentials, access tokens, secrets, or environment-specific connection strings.
- The public HAPI endpoint is used as the FHIR data source.
- Execution results and screenshots should be included only when captured from the actual Fabric run.
