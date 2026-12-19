<<<<<<< HEAD
<<<<<<< HEAD
# ETL-Orchestration-Using-Python-Airflow-Astronomer-Astro-CLI-PostgreSQL-Docker-DAGs-hooks
=======
Overview
========
=======
# Live Weather ETL Pipeline — Apache Airflow & Astro CLI
>>>>>>> 378ad48 (docs: add complete README with DAG nodes, connections and matrices)

Containerized batch ETL pipeline that extracts real-time meteorological telemetry from a REST API via Airflow's `HttpHook`, transforms and normalizes JSON payloads in Python, and loads structured observations into PostgreSQL. Orchestrated locally with **Astronomer Astro CLI** and **Docker**.

---

## Table of Contents

1. [Executive Summary & Value Proposition](#executive-summary--value-proposition)
2. [System Architecture & Container Topology](#system-architecture--container-topology)
3. [DAG Nodes, Edges & Data Contracts](#dag-nodes-edges--data-contracts)
4. [Connections, Secrets & Configuration Matrix](#connections-secrets--configuration-matrix)
5. [Execution Semantics, Retries & Idempotency](#execution-semantics-retries--idempotency)
6. [Tech Stack & Dependency Matrix](#tech-stack--dependency-matrix)
7. [Repository Layout](#repository-layout)
8. [Local Setup & Verification](#local-setup--verification)
9. [Testing & Quality Gates](#testing--quality-gates)

---

## Executive Summary & Value Proposition

Rather than relying on standalone scripts or ad-hoc cron jobs, this project demonstrates production-oriented workflow orchestration:

| Dimension | Approach in This Project | Engineering Benefit |
| :--- | :--- | :--- |
| **Ingestion** | Airflow `HttpHook` bound to Connections | Decouples hosts, auth, and endpoints from `dags/ETL_Weather.py` |
| **Transformation** | Modular Python normalization & typing | Enforces consistent fields, units, and UTC timestamps |
| **Storage** | Relational persistence in PostgreSQL | Enables SQL analytics, indexing, and downstream BI consumption |
| **Runtime** | Astronomer Astro CLI + Docker | Reproducible local scheduler, webserver, triggerer, and DB stack |
| **Validation** | `astro dev parse` & `pytest` DAG checks | Catches import errors, cycles, and broken task graphs early |

---

## System Architecture & Container Topology

~~~text
+---------------------------------------------------------------------------------------------------+
|                                   Docker Network (Astro Dev Runtime)                              |
|                                                                                                   |
|  +------------------------+       +------------------------+       +----------------------------+  |
|  |   Airflow Scheduler    |       |   Airflow Webserver    |       |   Postgres Metadata DB     |  |
|  |  (DAG Parsing & Cron)  |       |   (UI :8080 & API)     |       |   (Task states, XComs)     |  |
|  +-----------+------------+       +-----------+------------+       +-------------+--------------+  |
|              |                                |                                  |                 |
|              +----------------+---------------+------------------+---------------+                 |
|                               |                                  |                                 |
|                               v                                  v                                 |
|                 +-----------------------------+       +--------------------+                        |
|                 |  ETL_Weather DAG Runner     |       |   Target Postgres  |                        |
|                 |  (dags/ETL_Weather.py)      |       |   (port 5432)      |                        |
|                 +--------------+--------------+       +---------+----------+                        |
|                                |                                 ^                                 |
+--------------------------------|---------------------------------|---------------------------------+
                                 | HTTPS (HttpHook)                | SQL / TCP (PostgresHook)
                                 v                                 |
                      +---------------------+                      |
                      | External Weather    |----------------------+
                      | REST API (JSON)     |
                      +---------------------+
~~~

- **Bind-mounted code:** `dags/`, `include/`, `plugins/`, and `tests/` are mounted into the Astro runtime containers for fast iteration.
- **Control vs. data plane:** Orchestration metadata lives in Airflow's metadata DB, while weather telemetry is persisted in the target PostgreSQL database.

---

## DAG Nodes, Edges & Data Contracts

In Airflow, each **node** is a task (or TaskFlow `@task`) and each **edge** (`>>`) defines execution order and the data handoff contract.

~~~text
[extract] ----(raw JSON / XCom)----> [transform] ----(normalized records)----> [load]
~~~

| Node (Task ID) | Responsibility | Hook / Operator | Input Contract | Output Contract | Primary Failure Modes |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`extract`** | Fetches current weather telemetry from the REST API | `HttpHook` (`GET`, endpoint, query params) | HTTP Connection (`conn_id`) + coordinates/city params | Raw JSON payload pushed to XCom | HTTP 429/5xx, timeouts, DNS/TLS errors |
| **`transform`** | Validates schema, normalizes units & timestamps | Python (`json`, `datetime`, optional `pandas`) | Raw JSON payload from `extract` | Typed records (`location`, `observed_at`, `temp_c`, `wind_kmh`, `weather_code`) | Missing keys, schema drift, TZ mismatch |
| **`load`** | Ensures target table exists & persists observations | `PostgresHook` / `psycopg2` / SQLAlchemy | Normalized records from `transform` | Inserted or upserted rows in PostgreSQL | Connection refused, locks, constraint errors |

### Data Handoff & Schema Notes
- **XCom scope:** Suitable for small JSON payloads; for high-volume or multi-MB batches, replace XCom payloads with object storage references (e.g., S3/GCS URI).
- **Time semantics:** Normalize `observed_at` and `ingested_at` to UTC (`TIMESTAMPTZ`) to avoid daylight-saving ambiguities.

---

## Connections, Secrets & Configuration Matrix

| Artifact / Surface | Purpose | Committed to Git? | Security & Operational Notes |
| :--- | :--- | :--- | :--- |
| `airflow_settings.yaml` | Declarative local Airflow Connections, Variables & Pools | Yes (non-secret defaults) | Keep free of production secrets or private keys |
| `.env.example` | Documents required environment variable names | Yes | Safe onboarding template for reviewers |
| `.env` | Local runtime overrides (e.g., local Postgres password) | **No** (`.gitignore`) | Copy from `.env.example` before `astro dev start` |
| Airflow UI (`Admin -> Connections`) | Runtime inspection/override of `conn_id` entries | N/A (Metadata DB) | Configure `host`, `schema`, `login`, `password`, `port`, `extra` |

### Reference Connection Profiles

| Connection Key | Conn Type | Host | Port | Database / Extra |
| :--- | :--- | :--- | :--- | :--- |
| Weather REST API (`http_conn_id`) | `HTTP` | Provider base URL | `443` / default | Optional JSON headers/params in `Extra` |
| Target PostgreSQL (`postgres_conn_id`) | `Postgres` | `postgres` (Docker net) or host | `5432` | Schema/DB name (e.g., `postgres`) |

---

## Execution Semantics, Retries & Idempotency

| Mechanism | Recommended Setting | Rationale |
| :--- | :--- | :--- |
| **Scheduling (`schedule`)** | Interval / cron expression | Aligns ingestion cadence with API update frequency |
| **Catchup (`catchup`)** | `False` | Prevents accidental burst backfills on first unpause |
| **Retries & Backoff** | `retries >= 2`, exponential delay | Absorbs transient API throttling and network blips |
| **Idempotency (`UPSERT`)** | Unique key on `(location, observed_at)` + `ON CONFLICT DO UPDATE` | Keeps retries and backfills duplicate-free |

---

## Tech Stack & Dependency Matrix

| Layer | Tools / Technologies | File / Surface |
| :--- | :--- | :--- |
| **Orchestration** | Apache Airflow, DAGs, Hooks (`HttpHook`, `PostgresHook`), Cron | `dags/ETL_Weather.py` |
| **Runtime** | Astronomer Astro CLI, Docker | `Dockerfile`, `.astro/` |
| **Transformation** | Python | `dags/ETL_Weather.py`, `requirements.txt` |
| **Storage** | PostgreSQL | Target DB (`5432`), `include/` |
| **Testing** | `pytest`, Astro DAG integrity suite | `tests/`, `.astro/test_dag_integrity_default.py` |

---

## Repository Layout

~~~text
.
├── .astro/                   # Astro CLI metadata & default DAG integrity test
├── dags/
│   ├── .airflowignore        # Excludes non-DAG files from scheduler scans
│   └── ETL_Weather.py        # Main Extract -> Transform -> Load DAG
├── include/                  # SQL DDL/DML scripts & helper modules
├── plugins/                  # Custom Airflow hooks, operators, or sensors
├── tests/                    # Automated pytest suites (import, cycle, task checks)
├── airflow_settings.yaml     # Local Airflow connections & variables
├── Dockerfile                # Astro Runtime container definition
├── packages.txt              # OS packages installed at build time
├── requirements.txt          # Python dependencies
└── .env.example              # Environment variable template
~~~

---

## Local Setup & Verification

### Prerequisites
- [Docker](https://docs.docker.com/get-docker/) running locally
- [Astronomer Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli)

### Step-by-Step Commands

```bash
git clone [https://github.com/IbrahimSch23/ETL-Weather-Orchestration-Using-Python-Airflow-Astronomer-Astro-CLI-PostgreSQL-Docker-DAGs-hooks.git](https://github.com/IbrahimSch23/ETL-Weather-Orchestration-Using-Python-Airflow-Astronomer-Astro-CLI-PostgreSQL-Docker-DAGs-hooks.git)
cd ETL-Weather-Orchestration-Using-Python-Airflow-Astronomer-Astro-CLI-PostgreSQL-Docker-DAGs-hooks

cp .env.example .env
astro dev start
```

1. Open **Airflow UI** at `http://localhost:8080` (`admin` / `admin`).
2. Confirm HTTP and PostgreSQL connections under **Admin -> Connections**.
3. Unpause and trigger **`ETL_Weather`**, then inspect task logs in **Grid / Graph** view.
4. Query PostgreSQL to confirm persisted rows.

---

## Testing & Quality Gates

| Check | Command | What It Verifies |
| :--- | :--- | :--- |
| DAG parsing & syntax | `astro dev parse` | Zero import errors, valid DAG definitions |
| Unit & integrity tests | `pytest tests/` | Graph structure, cycles, expected tasks/tags |
| Container health | `astro dev ps` | Scheduler, webserver, triggerer, and DB status |

---

<<<<<<< HEAD
The Astronomer CLI is maintained with love by the Astronomer team. To report a bug or suggest a change, reach out to our support.
>>>>>>> 697b4d1 (feat: add Airflow weather ETL pipeline with Astro CLI)
=======
>>>>>>> 378ad48 (docs: add complete README with DAG nodes, connections and matrices)
