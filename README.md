# Data Platform — Airflow + Jenkins

An Apache Airflow data pipeline packaged in Docker and delivered by a Jenkins
CI/CD pipeline. It demonstrates a full "test → gate → deploy" workflow for a
small finance data platform: linting, DAG governance rules, unit tests, an
end-to-end DAG dry run, and a two-speed deployment strategy (fast sync vs.
full rebuild) targeting separate dev and prod Airflow environments.

---

## Table of Contents

- [Overview](#overview)
- [Project Structure](#project-structure)
- [The Pipeline: `daily_revenue_pipeline`](#the-pipeline-daily_revenue_pipeline)
- [Configuration](#configuration)
- [Testing](#testing)
- [CI/CD with Jenkins](#cicd-with-jenkins)
- [Two-Speed Deployment](#two-speed-deployment)
- [How `dev` and `main` Work](#how-dev-and-main-work)
- [Running Jenkins Locally](#running-jenkins-locally)
- [Running Locally](#running-locally)
- [Governance Rules](#governance-rules)

---

## Overview

| Concern | Technology |
| --- | --- |
| Orchestration | Apache Airflow 2.10.4 (Python 3.11) |
| Packaging | Docker (`apache/airflow:2.10.4-python3.11` base image) |
| CI/CD | Jenkins (declarative pipeline in `Jenkinsfile`) |
| Linting | Ruff 0.7.3 |
| Testing | Pytest 8.3.3 (unit / integration / DAG integrity suites) |
| Storage | SQLite (Airflow metadata DB + a small warehouse DB) |

The example domain is daily revenue: raw orders are cleaned, net revenue is
calculated after tax, the results are aggregated per day in SQL, and a data
quality operator fails the DAG if too few rows were produced.

---

## Project Structure

```
data-platform-airflow-jenkins/
├── config/
│   ├── dev.env                 # Dev environment variables
│   └── prod.env                # Prod environment variables
├── dags/
│   └── finance/
│       └── daily_revenue_dag.py
├── include/
│   ├── sql/
│   │   └── aggregate_revenue.sql   # Daily aggregation SQL
│   └── utils/
│       └── transforms.py           # Pure transformation functions
├── plugins/
│   └── custom_operators/
│       └── row_count_operator.py   # Custom data quality operator
├── tests/
│   ├── dag_integrity/          # Import errors + governance policy gates
│   ├── integration/            # Full DAG dry run
│   └── unit/                   # Transforms + custom operator tests
├── .gitignore
├── Dockerfile
├── Jenkinsfile
├── requirements.txt            # pytest, ruff (installed into the image)
└── README.md
```

Key directories:

- **`dags/`** — Airflow DAG definitions (organized by domain, e.g. `finance/`).
- **`include/`** — shared, non-DAG assets: SQL scripts and pure Python
  transforms that the DAGs import.
- **`plugins/`** — custom Airflow plugins such as `RowCountCheckOperator`.
- **`tests/`** — three pytest suites that run in CI inside the built image.
- **`config/`** — per-environment `.env` files passed to containers with
  `docker run --env-file`.

---

## The Pipeline: `daily_revenue_pipeline`

```mermaid
flowchart LR
    A["extract_transform_load<br/>(TaskFlow @task)"] --> B["verify_daily_revenue_rows<br/>(RowCountCheckOperator)"]

    subgraph ETL ["Extract · Transform · Load"]
        A1["Raw orders"] --> A2["clean_and_calculate_net()<br/>drop invalid rows, apply 12% tax"]
        A2 --> A3["SQLite: &lt;schema&gt;_raw_orders"]
        A3 --> A4["aggregate_revenue.sql<br/>SQLite: &lt;schema&gt;_daily_revenue"]
    end

    subgraph DQ ["Data Quality Gate"]
        B1["COUNT(*) on &lt;schema&gt;_daily_revenue"]
        B1 --> B2{"rows >= min_expected_rows?"}
        B2 -->|yes| B3["PASS ✅"]
        B2 -->|no| B4["FAIL ❌ task fails"]
    end

    A -.-> A1
    A4 -.-> B1
```

`dags/finance/daily_revenue_dag.py` defines a daily DAG
(`dag_id=daily_revenue_pipeline`, `catchup=False`, tags `finance` / `revenue`,
owned by `finance-data-eng` with 2 retries).

```
extract_transform_load  ──>>  verify_daily_revenue_rows
        (TaskFlow @task)            (RowCountCheckOperator)
```

1. **`extract_transform_load`**
    - Generates a small set of raw orders (in a real system this would read
      from a source system).
    - Calls `clean_and_calculate_net()` from `include/utils/transforms.py`,
      which drops invalid rows (non-positive or missing amounts, missing
      dates) and computes `net_amount = gross * (1 - tax_rate)` (default 12%).
    - Writes cleaned rows into a SQLite warehouse DB
      (`/tmp/<schema>_warehouse.db`) into the `<schema>_raw_orders` table.
    - Runs `include/sql/aggregate_revenue.sql`, which creates and populates
      `<schema>_daily_revenue` with per-day `total_net_revenue` and
      `order_count`.
2. **`verify_daily_revenue_rows`**
    - `RowCountCheckOperator` (from `plugins/`) counts rows in
      `<schema>_daily_revenue` and **fails the task** if the count is below
      `AIRFLOW_VAR_MIN_EXPECTED_ROWS`, providing a lightweight data quality
      gate.

Schema name and minimum row threshold come from environment variables, so the
same code deploys to dev (`analytics_dev`, min 1 row) and prod
(`analytics_prod`, min 2 rows).

---

## Configuration

Environment files live in `config/` and are injected at container start:

| Variable | `config/dev.env` | `config/prod.env` | Purpose |
| --- | --- | --- | --- |
| `APP_ENV` | `dev` | `prod` | Environment label |
| `AIRFLOW_VAR_TARGET_SCHEMA` | `analytics_dev` | `analytics_prod` | Target warehouse schema/table prefix |
| `AIRFLOW_VAR_MIN_EXPECTED_ROWS` | `1` | `2` | Minimum rows for the quality check |

The `Dockerfile` also sets:

- `PYTHONPATH=/opt/airflow:/opt/airflow/plugins` — lets DAGs import from
  `include/` and `plugins/`.
- `AIRFLOW__CORE__LOAD_EXAMPLES=False` — no bundled example DAGs.
- `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////opt/airflow/data/airflow.db`
  — Airflow metadata DB on the `airflow-*-data` volume.

---

## Testing

All tests run **inside the built Docker image** so CI uses the exact runtime
it will deploy.

These commands run **the exact same gates Jenkins runs, locally** — so you
can verify a change in seconds without waiting for a full CI build. Each
`docker run --rm` executes one gate inside the *same image* CI will test,
so "works on my machine" really means "works in the pipeline image".

```bash
# 1. Build the candidate image (tagged :local so it won't collide with
#    Jenkins' dev-<build number> tags)
docker build -t airflow-data-platform:local .

# 2. Lint (CI Case 1) — style + static errors
docker run --rm airflow-data-platform:local \
  bash -c "ruff check dags include plugins tests"

# 3. DAG integrity + governance rules (CI Case 1) — no import errors,
#    and every DAG must satisfy catchup/owner/retries/tag policy
docker run --rm airflow-data-platform:local \
  bash -c "pytest tests/dag_integrity -v"

# 4. Unit tests (CI Case 2) — transforms + RowCountCheckOperator
docker run --rm airflow-data-platform:local \
  bash -c "pytest tests/unit -v"

# 5. Integration dry run (CI Case 2) — executes the whole DAG end-to-end.
#    `airflow db migrate` runs first because dag.test() needs an
#    initialized Airflow metadata DB.
docker run --rm airflow-data-platform:local bash -c \
  "airflow db migrate && pytest tests/integration -v"
```

> **Why the `bash -c` wrapper?** The Airflow base image's entrypoint
> rewrites any bare command (`ruff`, `pytest`, …) into `airflow <command>`,
> which fails. Wrapping in `bash -c` runs the real binary — this is exactly
> how the `Jenkinsfile` invokes them too.

Test suites:

| Suite | File | What it verifies |
| --- | --- | --- |
| DAG integrity | `tests/dag_integrity/test_dag_integrity.py` | No DAG import errors, at least one DAG discovered, and every DAG satisfies governance rules (below) |
| Unit | `tests/unit/test_transforms_and_operators.py` | Transform correctness (row filtering, net amount math) and `RowCountCheckOperator` pass/fail behaviour |
| Integration | `tests/integration/test_dag_dry_run.py` | `daily_revenue_pipeline` executes end-to-end via `dag.test()` for `2026-01-02` and finishes in state `success` |

---

## CI/CD with Jenkins

The declarative pipeline in `Jenkinsfile` runs on every build:

```mermaid
flowchart LR
    S1["1. Build Candidate<br/>docker build"] --> S2

    subgraph S2 ["2. Lint & Governance (parallel)"]
        direction TB
        L1["Ruff lint<br/>dags include plugins tests"]
        L2["DAG integrity +<br/>policy rules"]
    end

    S2 --> S3["3. Unit tests<br/>pytest tests/unit"]
    S3 --> S4["Integration dry run<br/>airflow db migrate + pytest"]
    S4 --> S5{"4. Changed files?"}
    S5 -->|"Dockerfile /<br/>requirements / plugins"| S6["FULL_REBUILD"]
    S5 -->|everything else| S7["FAST_SYNC"]
    S6 --> S8{"branch?"}
    S7 --> S8
    S8 -->|dev| S9["5. Deploy Dev<br/>:8081"]
    S8 -->|main| S10["6. Manual approval<br/>then Deploy Prod :8080"]
    S9 --> S11["post: remove image"]
    S10 --> S11
```

```
1. Build Candidate Test Image        docker build -t airflow-data-platform:<branch>-<build>
2. CI Case 1 (parallel)
   ├─ Ruff Code Linting              ruff check dags include plugins tests
   └─ DAG Integrity & Policy Rules   pytest tests/dag_integrity
3. CI Case 2
   ├─ Unit Tests                     pytest tests/unit
   └─ Dry-Run Test                   airflow db migrate && pytest tests/integration
4. Detect Deployment Mode            (dev/main only — see below)
5. Deploy to Dev Airflow  :8081      (branch `dev`)
6. Deploy to Prod Airflow :8080      (branch `main`, manual approval gate)
post: always                        remove the candidate image
```

- **Branch `dev`** deploys to a container named `airflow-dev` on **port 8081**
  using `config/dev.env`.
- **Branch `main`** deploys to `airflow-prod` on **port 8080** using
  `config/prod.env`, behind a manual `input` approval step:
  *"Approve release to Production Airflow?"*.
- The candidate image is always cleaned up in the `post { always }` block.

---

## Two-Speed Deployment

The **Detect Deployment Mode** stage diffs the last commit to choose between
two delivery paths:

| Mode | Trigger | Action |
| --- | --- | --- |
| `FAST_SYNC` | Only DAG/SQL/transform code changed | `docker cp ./dags/.` and `docker cp ./include/.` into the **already running** container — no restart, near-instant delivery |
| `FULL_REBUILD` | Changes touch `Dockerfile`, `requirements.txt`, or `plugins/` | Stop and recreate the container from the freshly built image (`airflow db migrate`, admin user creation, `airflow standalone`) |

This keeps day-to-day DAG iteration fast while still guaranteeing a clean
rebuild whenever the runtime image itself changes.

---

## How `dev` and `main` Work

```mermaid
flowchart LR
    F["feature branch"] -->|"PR / merge"| D["dev branch"]
    D -->|"Jenkins: build + all tests<br/>deploy to Dev :8081"| DR["Dev Airflow<br/>(analytics_dev)"]
    D -->|"manual merge / PR"| M["main branch"]
    M -->|"Jenkins: build + all tests<br/>+ manual approval gate"| PR["Prod Airflow<br/>(analytics_prod, :8080)"]
```

The short answer: **the `Jenkinsfile` itself adds no restriction on merging
`dev` into `main`** — whether you *can* merge is decided by your Git host's
branch protection settings, not by this pipeline. What the pipeline does
guarantee is that **`main` can never deploy to production without passing
everything first**:

1. **Every push runs the full CI suite on that branch.** Jenkins builds the
   image and runs lint, DAG integrity, unit, and integration tests regardless
   of branch. If any stage fails, the build goes red and no deploy stage runs.
2. **Merging `dev` → `main` is a normal git operation.** If the repo has no
   branch protection rules, anyone with write access can merge freely — even
   with a failing or unrun `dev` build. If you want to *require* that `dev`
   passed before merging (e.g. GitHub "Require status checks to pass"), that
   must be configured in the repo settings — it is not enforced by this code.
3. **`main` re-verifies on its own.** Even after a merge, Jenkins reruns the
   entire test suite against the merged `main`. So a bad merge that breaks
   tests will fail CI and never reach the deploy stage.
4. **Production still needs a human.** The `input` step
   (*"Approve release to Production Airflow?"*) pauses the `main` build and
   waits for someone to click *Proceed* in the Jenkins UI. So prod gets:
   passing tests **+** explicit manual approval, every time.
5. **Watch out for the changed-file diff.** Deployment mode is decided by
   `git diff HEAD~1 HEAD` (the last commit only). On `main`, a merge commit's
   "last commit" diff may not reflect everything that changed since the
   previous deploy — worth keeping in mind if you squash-merge vs.
   merge-commit.

Typical flow: push to `dev` → CI passes → auto-deploy to Dev Airflow (:8081)
→ verify the DAG there → open a PR `dev` → `main` → merge → CI passes on
`main` → Jenkins asks for approval → approve → deploy to Prod (:8080).

---

## Running Jenkins Locally

This repo ships the `Jenkinsfile`; the Jenkins server itself runs as a local
Docker container on your machine.

### Ports used in this project

| Service | URL | Notes |
| --- | --- | --- |
| Jenkins UI | http://localhost:8088 | Local Jenkins server (container `jenkins`) |
| Dev Airflow | http://localhost:8081 | Deployed by the pipeline on `dev` (`admin`/`admin`) |
| Prod Airflow | http://localhost:8080 | Deployed by the pipeline on `main`, manual approval gate |

### Local Jenkins setup

| Piece | Value |
| --- | --- |
| Image | `jenkins-with-docker` (Jenkins LTS + Docker CLI + git) |
| Container | `jenkins` (the previous container is kept stopped as `jenkins-previous`) |
| State volume | `jenkins_home` (config, jobs, build history) |
| Job | `data-platform-airflow` (display name **Data Platform Airflow**) |
| Branches tracked | `dev` and `main` of this repo, via a local `file://` remote |
| Branch indexing | every 60 seconds (periodic folder trigger) |

The Docker socket is mounted into the container so the pipeline can build
images and start Airflow containers on the host daemon, and this repository
is mounted read-only at its host path so Jenkins can clone it. Because the
remote is a local directory, the container runs with
`-Dhudson.plugins.git.GitSCM.ALLOW_LOCAL_CHECKOUT=true` (Jenkins blocks
local `file://` checkouts by default).

### Start / stop

```bash
docker start jenkins     # then open http://localhost:8088
docker stop jenkins
```

Log in with your Jenkins user (the accounts created during initial setup:
`admin` / `johnjayme993`). Then open **Data Platform Airflow** → a branch
(`dev` / `main`) → **Build History** → the build → **Stage View** to watch
each stage execute live.

After pushing commits, either wait up to a minute for the next branch
indexing or click **Scan Repository Now** on the job.

---

## Running Locally

Requires Docker.

```bash
# Build the image
docker build -t airflow-data-platform:local .

# Start dev Airflow on http://localhost:8081
docker run -d --name airflow-dev \
  --env-file config/dev.env \
  -v airflow-dev-data:/opt/airflow/data \
  -p 8081:8080 \
  airflow-data-platform:local \
  bash -c "airflow db migrate && (airflow users create --username admin --password admin \
    --firstname Admin --lastname User --role Admin --email admin@example.com || true) \
    && airflow standalone"
```

Then open <http://localhost:8081> and trigger `daily_revenue_pipeline`.

> **Note:** the bootstrap command above creates a default `admin` / `admin`
> account for local development only. Do not reuse these credentials outside
> a local sandbox — set strong credentials (or use a secrets backend) before
> exposing dev/prod instances.

---

## Governance Rules

Enforced automatically by `tests/dag_integrity/test_dag_governance_standards.py`
on every CI run — a DAG failing any of these breaks the build:

1. `catchup` must be `False`.
2. `owner` must be set and must not be the default `airflow`.
3. `retries` must be at least `1`.
4. At least one classification tag must be present.
