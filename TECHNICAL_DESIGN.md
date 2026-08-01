# Executive Insight Agent — Technical Design & Build Guide

**Version:** 1.0 · Development phase · Companion to the Scope of Work.
**Audience:** the engineers building v1.
**How to read this:** it is ordered the way you should build. Sections 1–4 are the design you need in your head before you type. Section 5 onward is a **step-by-step build order** — each phase has a goal, the exact steps, what to use, and a "done when" check. Build the **thin vertical slice (Phases 0–5) first**, then add breadth and depth.

---

## Table of contents

1. [Guiding principles](#1-guiding-principles)
2. [Architecture recap & the request lifecycle](#2-architecture-recap--the-request-lifecycle)
3. [Technology & versions](#3-technology--versions)
4. [Repository layout](#4-repository-layout)
5. [Phase 0 — Prerequisites & environment](#5-phase-0--prerequisites--environment)
6. [Phase 1 — The Metrics Store (schema)](#6-phase-1--the-metrics-store-schema)
7. [Phase 2 — Nightly Sync: the thin ETL slice](#7-phase-2--nightly-sync-the-thin-etl-slice)
8. [Phase 3 — Tools + Agent: first end-to-end answer](#8-phase-3--tools--agent-first-end-to-end-answer)
9. [Phase 4 — Backend (FastAPI + streaming + memory)](#9-phase-4--backend-fastapi--streaming--memory)
10. [Phase 5 — Mobile app (Expo / React Native)](#10-phase-5--mobile-app-expo--react-native)
11. [Phase 6 — Breadth: all KPIs + Ngage + identity](#11-phase-6--breadth-all-kpis--ngage--identity)
12. [Phase 7 — Depth: the diagnose flow, recovery, memory, eval](#12-phase-7--depth-the-diagnose-flow-recovery-memory-eval)
13. [Phase 8 — Harden & ship](#13-phase-8--harden--ship)
14. [Cross-cutting: cost, privacy, security, observability](#14-cross-cutting-concerns)
15. [Build order at a glance](#15-build-order-at-a-glance)

---

## 1. Guiding principles

Keep these in mind at every decision point.

1. **Thin slice before breadth.** Get **one** KPI flowing all the way — DevLake → one table → one tool → the agent answers one real question → you see it on your phone — *before* you build the other twenty. It de-risks every integration boundary at once.
2. **The agent only ever reads the Metrics Store.** It never queries DevLake, Grafana, or Ngage live. This is what keeps cost and load near zero and latency low.
3. **Grafana is the source of truth for metric definitions.** You copy the SQL behind each panel; you do not invent new formulas. If leadership already trusts a number on a dashboard, reproduce it exactly.
4. **Everything that changes is config, not code.** Which panels to sync, which projects exist, the model name, rate limits — all live in config/registry tables so you can change them without a deploy.
5. **Ground every claim; prefer "I don't know."** The agent must answer from tool data only. A confident wrong answer about a project or a person is worse than "I don't have that data."
6. **Treat people data as radioactive.** Attendance and performance never leave the building as raw records. See [§14.2](#142-data-privacy-non-negotiable).

---

## 2. Architecture recap & the request lifecycle

Three moving parts: a **nightly sync** that fills the **Metrics Store**, an **agent** that reads it through **tools**, and a **backend + app** the executive talks to. (The polished architecture diagram is in the Scope of Work; this guide focuses on how a single request flows and what to build.)

```mermaid
sequenceDiagram
    autonumber
    actor Exec as Executive (app)
    participant API as FastAPI backend
    participant AG as Agent (LangGraph + Gemini)
    participant T as KPI tools
    participant DB as Metrics Store (Postgres)

    Exec->>API: POST /messages  "Why is Project X behind?"  (JWT)
    API->>API: authz (leader role) + open SSE stream
    API->>AG: run(question, thread_id=conversation_id)
    loop reasoning loop
        AG->>AG: plan — what data do I need?
        AG->>T: call tool (e.g. diagnose_project("X"))
        T->>DB: parameterised SQL (read-only)
        DB-->>T: rows
        T-->>AG: small JSON (values + as_of)  |  {error} on failure
        AG->>AG: enough to answer? if not, loop
    end
    AG-->>API: streamed tokens + tool events
    API-->>Exec: SSE: tool_call / token / done
    API->>DB: append messages + audit row
```

The **nightly sync** runs on a schedule, independently:

```mermaid
flowchart LR
    C([cron ~06:00]) --> E[Extract<br/>run panel SQL vs DevLake replica]
    N[Ngage API] --> P[Pull HR<br/>attendance + performance]
    E --> TR[Transform<br/>normalise · map identities · derive KPIs]
    P --> TR
    TR --> L[Load<br/>upsert into Metrics Store]
    L --> PR[Prune > 6 months]
    PR --> V{Validate<br/>freshness + row counts}
    V -- ok --> R[(ready)]
    V -- fail --> A[alert + keep last snapshot]
```

---

## 3. Technology & versions

> **Decision — the stack.** Python everywhere on the backend (matches your existing model code), one mobile codebase, one database that doubles as the agent's memory store. Every choice is free/open-source except optionally the LLM tier.

| Concern | Use | Notes |
|---|---|---|
| Language (backend/ETL/agent) | **Python 3.12+** | |
| API framework | **FastAPI** + **Uvicorn** | async, native SSE streaming |
| Agent framework | **LangGraph** (`create_react_agent`) | the reasoning loop, retries, memory for free |
| LLM binding | **`langchain-google-genai`** → `ChatGoogleGenerativeAI` | `.bind_tools`, `max_retries` |
| LLM (direct, optional) | **`google-genai`** (`from google import genai`) | for embeddings / context caching if needed |
| Agent memory | **`langgraph-checkpoint-postgres`** → `PostgresSaver` | persists conversations in the same Postgres |
| Model | **Gemini Flash, free tier** (`gemini-2.5-flash`; use the newest free Flash in AI Studio) + **Flash-Lite** as the cheap fallback | set via `GEMINI_MODEL` env — never hard-code |
| Metrics Store | **PostgreSQL 16** | structured KPI tables + agent memory + audit |
| Source (dev data) | **DevLake DB** (MySQL by default; PG in some installs) | connect via SQLAlchemy so either works; **use a read-replica** |
| DB access | **SQLAlchemy 2.x** + `psycopg` (PG) / `PyMySQL` (DevLake) | |
| Migrations | **Alembic** (or plain versioned `.sql`) | |
| Scheduler | **cron** (v1) → Prefect/Airflow later | one daily job doesn't need an orchestrator yet |
| HTTP client (Ngage) | **httpx** | async, timeouts, retries |
| Retries/backoff | **tenacity** | for Ngage + DevLake transient errors |
| Config | **pydantic-settings** (`.env`) | |
| Auth | **JWT** (`pyjwt`) + **passlib[bcrypt]** | leader allowlist for v1 |
| Mobile | **Expo (React Native)**, **expo-router** | Android-first; iOS later for free |
| Mobile streaming | **`expo/fetch` streaming** (SDK 52+) or **`react-native-sse`** | consume the SSE endpoint |
| Mobile storage/state | **expo-secure-store** (token) + **@tanstack/react-query** | |
| Containers | **Docker + docker-compose** | Postgres + backend + cron job |
| Tests/eval | **pytest** + a **golden-question eval harness** | |

`requirements.txt` (backend/agent/pipeline can share one venv to start):

```
fastapi
uvicorn[standard]
sqlalchemy>=2
psycopg[binary]
pymysql
alembic
pydantic
pydantic-settings
python-dotenv
pyjwt
passlib[bcrypt]
httpx
tenacity
pyyaml
langgraph
langchain
langchain-google-genai
langgraph-checkpoint-postgres
google-genai
pytest
```

---

## 4. Repository layout

A single repo (monorepo) keeps the moving parts in view. Start here; split into services later only if you must.

```
executive-insight-agent/
├─ docker-compose.yml            # postgres + backend + sync (cron)
├─ .env.example
├─ Makefile                      # make db, make sync, make api, make eval
├─ metrics_store/
│  ├─ migrations/                # alembic or 001_init.sql, 002_...
│  └─ seeds/                     # dim_employee.csv, identity_map.csv, projects.csv
├─ pipeline/                     # the nightly sync
│  ├─ registry.yaml              # panel registry (dashboard/panel → SQL → table)
│  ├─ extract.py                 # run panel SQL vs DevLake
│  ├─ ngage.py                   # pull attendance + performance
│  ├─ transform.py               # normalise + identity map + derived KPIs
│  ├─ load.py                    # upserts
│  ├─ validate.py                # freshness + row counts + alert
│  └─ run_sync.py                # orchestrates the 5 steps; cron entrypoint
├─ agent/
│  ├─ tools.py                   # KPI tools over the Metrics Store
│  ├─ prompts.py                 # system prompt(s)
│  ├─ graph.py                   # build the LangGraph agent
│  └─ eval/                      # golden questions + runner
├─ backend/
│  ├─ main.py                    # FastAPI app + routes
│  ├─ auth.py                    # JWT + leader allowlist
│  ├─ chat.py                    # SSE streaming endpoint
│  ├─ store.py                   # conversations, messages, audit
│  └─ config.py                  # pydantic-settings
├─ shared/
│  └─ db.py                      # SQLAlchemy engines (store + devlake)
└─ mobile/                       # Expo app
   ├─ app/                       # expo-router screens: login, chats, chat/[id]
   ├─ lib/api.ts                 # fetch + SSE client
   └─ ...
```

`.env.example` (the single source of secrets/config):

```bash
# --- Metrics Store (our Postgres) ---
STORE_DB_URL=postgresql+psycopg://eia:eia@localhost:5432/eia

# --- DevLake source (read-replica; MySQL by default) ---
DEVLAKE_DB_URL=mysql+pymysql://readonly:***@devlake-replica:3306/lake

# --- Ngage ---
NGAGE_BASE_URL=https://ngage.internal/api
NGAGE_TOKEN=***

# --- LLM ---
GEMINI_API_KEY=***
GEMINI_MODEL=gemini-2.5-flash          # use newest free-tier Flash
GEMINI_MODEL_LIGHT=gemini-2.5-flash-lite
GEMINI_MAX_CONCURRENCY=2               # stay under free-tier RPM
USE_VERTEX=false                       # true → no training on prompts (sensitive data)

# --- Auth ---
JWT_SECRET=***
JWT_TTL_MIN=720
LEADER_EMAILS=ceo@corp.com,cto@corp.com

# --- Sync ---
RETENTION_MONTHS=6
ALERT_WEBHOOK=https://hooks.slack.com/...
```

---

## 5. Phase 0 — Prerequisites & environment

**Goal:** everyone can run Postgres locally, hit DevLake read-only, and call Gemini — before any feature work.

**Steps**

1. **Secure access (do this first; it blocks everything).**
   - A **read-only DevLake DB user**, ideally on a **replica** (never the primary). Confirm the DB flavour (MySQL vs Postgres) and get the connection string.
   - **Export the Grafana dashboard JSON** for every dashboard in scope (Grafana → Dashboard → *Share → Export → Save to file*, or `GET /api/dashboards/uid/{uid}` with a Grafana API token). You will mine each panel's `rawSql` from these in Phase 2.
   - **Ngage API access:** base URL + a scoped token, and written confirmation from HR of *which fields* you may use.
   - A **Gemini API key** from Google AI Studio.
2. **Local infra.** `docker-compose up -d postgres`. Minimal compose:
   ```yaml
   services:
     postgres:
       image: postgres:16
       environment: { POSTGRES_USER: eia, POSTGRES_PASSWORD: eia, POSTGRES_DB: eia }
       ports: ["5432:5432"]
       volumes: ["pgdata:/var/lib/postgresql/data"]
   volumes: { pgdata: {} }
   ```
3. **Python env.** `python -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt`.
4. **Smoke-test each boundary independently** (a script per boundary, ~10 lines each):
   - connect to the Metrics Store,
   - connect to DevLake and `SELECT 1` + list a few tables,
   - call Ngage `/health` (or any read endpoint),
   - call Gemini with a one-line prompt.
5. **Repo + CI skeleton:** create the folder layout above, add `Makefile`, `.env.example`, linting (`ruff`), and `pytest`.

**Done when:** all four smoke tests pass on every developer's machine and in CI.

> **Why smoke-test boundaries first:** the four integration points (DevLake, Ngage, Gemini, Postgres) are where projects stall. Prove each one in isolation on day one, so later failures are obviously *your* code, not access/creds.

---

## 6. Phase 1 — The Metrics Store (schema)

**Goal:** the target schema exists and dimension tables are seeded.

**Design.** Star-ish schema: small **dimension** tables (people, projects) + **fact** tables (daily grains) + **meta/config** tables. Everything carries `data_as_of` so the agent can tell the user how fresh the answer is. Facts are **idempotent upserts** keyed by their natural grain so re-running a sync is safe.

```mermaid
erDiagram
    dim_employee ||--o{ identity_map : has
    dim_employee ||--o{ fact_contribution_daily : contributes
    dim_employee ||--o{ fact_attendance_daily : attends
    dim_employee ||--o{ fact_performance_period : rated
    dim_project  ||--o{ fact_delivery_daily : measured
    dim_project  ||--o{ fact_code_quality_daily : measured
    dim_project  ||--o{ fact_contribution_daily : on

    dim_employee { text employee_id PK  text full_name  text team  text role  bool active }
    identity_map { text source_system  text source_login  text employee_id FK }
    dim_project  { text project_key PK  text name  text board_id  text repo  bool active }
    fact_delivery_daily      { date snapshot_date  text project_key FK  numeric velocity  numeric cycle_time_hours  int pr_throughput  numeric pr_merge_hours  numeric deploy_freq  int issues_done  int issues_open  timestamptz data_as_of }
    fact_code_quality_daily  { date snapshot_date  text project_key FK  int bugs  int vulnerabilities  int code_smells  numeric coverage_pct  numeric duplication_pct  text quality_gate  int tech_debt_min  timestamptz data_as_of }
    fact_contribution_daily  { date snapshot_date  text employee_id FK  text project_key FK  int commits  int prs_opened  int prs_merged  int reviews  int issues_closed  timestamptz data_as_of }
    fact_attendance_daily    { date snapshot_date  text employee_id FK  text status  numeric hours_logged  timestamptz data_as_of }
    fact_performance_period  { date period_start  date period_end  text employee_id FK  numeric score  text rating  timestamptz data_as_of }
    panel_registry { int id PK  text dashboard_uid  int panel_id  text kpi_key  text target_table  text raw_sql  jsonb params  bool enabled }
    meta_sync_run  { bigint run_id PK  timestamptz started_at  timestamptz finished_at  text status  jsonb rows_by_table  text error }
```

**Steps**

1. Write `metrics_store/migrations/001_init.sql` (excerpt — the load-bearing bits):

   ```sql
   CREATE TABLE dim_employee (
     employee_id text PRIMARY KEY, full_name text, team text, role text, active boolean DEFAULT true
   );
   CREATE TABLE identity_map (
     source_system text NOT NULL,      -- 'github' | 'jira'
     source_login  text NOT NULL,
     employee_id   text NOT NULL REFERENCES dim_employee,
     PRIMARY KEY (source_system, source_login)
   );
   CREATE TABLE dim_project (
     project_key text PRIMARY KEY, name text, board_id text, repo text, active boolean DEFAULT true
   );

   CREATE TABLE fact_delivery_daily (
     snapshot_date date NOT NULL,
     project_key   text NOT NULL REFERENCES dim_project,
     velocity numeric, cycle_time_hours numeric, pr_throughput int,
     pr_merge_hours numeric, deploy_freq numeric, issues_done int, issues_open int,
     data_as_of timestamptz NOT NULL DEFAULT now(),
     PRIMARY KEY (snapshot_date, project_key)
   );
   -- fact_code_quality_daily, fact_contribution_daily, fact_attendance_daily,
   -- fact_performance_period: same pattern, PK = (grain columns).

   CREATE TABLE panel_registry (
     id serial PRIMARY KEY, dashboard_uid text, panel_id int, kpi_key text,
     target_table text, raw_sql text, params jsonb DEFAULT '{}', enabled boolean DEFAULT true
   );
   CREATE TABLE meta_sync_run (
     run_id bigserial PRIMARY KEY, started_at timestamptz, finished_at timestamptz,
     status text, rows_by_table jsonb, error text
   );

   -- indexes for the tools' typical filters
   CREATE INDEX ix_delivery_proj_date ON fact_delivery_daily(project_key, snapshot_date DESC);
   CREATE INDEX ix_contrib_emp_date   ON fact_contribution_daily(employee_id, snapshot_date DESC);
   CREATE INDEX ix_attend_emp_date    ON fact_attendance_daily(employee_id, snapshot_date DESC);
   ```

2. Apply it (`psql` or Alembic).
3. **Seed dimensions** from `metrics_store/seeds/`: `dim_project`, `dim_employee`, and a first pass of `identity_map` (email-derived). Keep seeds in CSV under version control; load with a tiny script or `\copy`.

**Done when:** `\dt` shows all tables and `SELECT count(*) FROM dim_project` returns your real projects.

> **Decision — daily grain + contribution facts.** Per-project-per-day facts make trends trivial ("velocity this week vs last"). The separate **`fact_contribution_daily`** (per person per project per day) is what later lets the agent answer *"is one person's drop-off driving the slip?"* — join it to attendance and you have the "why".

---

## 7. Phase 2 — Nightly Sync: the thin ETL slice

**Goal:** **one** panel's SQL runs against DevLake and lands correct rows in `fact_delivery_daily`, on a rolling window, safely re-runnable.

Do **one KPI end-to-end** here — resist loading everything. Pick the single most-trusted delivery panel.

**Steps**

1. **Mine the panel SQL.** Open the exported dashboard JSON, find the panel, copy `panel.targets[0].rawSql`. Add **one row** to `registry.yaml`:
   ```yaml
   - kpi_key: delivery_velocity
     dashboard_uid: abc123
     panel_id: 7
     target_table: fact_delivery_daily
     raw_sql: |
       SELECT DATE(i.resolution_date) AS snapshot_date,
              b.name               AS project_key,
              COUNT(*)             AS issues_done
       FROM issues i JOIN boards b ON ...
       WHERE $__timeFilter(i.resolution_date)
         AND ($project = 'ALL' OR b.name = $project)
       GROUP BY 1,2
     params: { project: "ALL" }
   ```
2. **Handle Grafana macros/variables.** Panel SQL contains Grafana-isms you must substitute before executing on a plain DB connection:
   - `$__timeFilter(col)` → `col BETWEEN :from AND :to`
   - `$__timeFrom()/$__timeTo()` → the rolling window bounds
   - `$project`, `$team`, … → registry `params` (loop over projects if needed)

   ```python
   # pipeline/extract.py  (core idea)
   import re, datetime as dt, sqlalchemy as sa

   def substitute(sql: str, params: dict, frm: dt.date, to: dt.date) -> tuple[str, dict]:
       binds = {"from": frm, "to": to}
       sql = re.sub(r"\$__timeFilter\(([^)]+)\)", r"\1 BETWEEN :from AND :to", sql)
       sql = sql.replace("$__timeFrom()", ":from").replace("$__timeTo()", ":to")
       for k, v in params.items():
           binds[k] = v
           sql = sql.replace(f"${k}", f":{k}")
       return sql, binds

   def extract(devlake: sa.Engine, entry: dict, frm, to):
       sql, binds = substitute(entry["raw_sql"], entry.get("params", {}), frm, to)
       with devlake.connect() as c:
           return [dict(r) for r in c.execute(sa.text(sql), binds).mappings()]
   ```
3. **Transform** (thin for now): coerce types, ensure `project_key` matches `dim_project`, attach `data_as_of = now()`. Identity mapping comes in Phase 6.
4. **Load** with an idempotent upsert:
   ```python
   # pipeline/load.py
   from sqlalchemy.dialects.postgresql import insert
   def upsert(store, table, rows, pk_cols):
       if not rows: return 0
       stmt = insert(table).values(rows)
       stmt = stmt.on_conflict_do_update(
           index_elements=pk_cols,
           set_={c.name: stmt.excluded[c.name] for c in table.c if c.name not in pk_cols})
       with store.begin() as cx: cx.execute(stmt)
       return len(rows)
   ```
5. **Prune & validate.**
   ```python
   # prune
   store.execute(text("DELETE FROM fact_delivery_daily WHERE snapshot_date < :cut"),
                 {"cut": date.today() - relativedelta(months=RETENTION_MONTHS)})
   # validate: freshness + non-empty; write meta_sync_run; alert on fail
   ```
   On failure: write `status='failed'` to `meta_sync_run`, POST to `ALERT_WEBHOOK`, and **do not** truncate — yesterday's snapshot stays.
6. **Orchestrate** in `run_sync.py` (extract → transform → load → prune → validate, wrapped in a `meta_sync_run` record) and wire a **cron** entry (or a compose `sync` service running `cron`): `0 6 * * *  python -m pipeline.run_sync`.

**Done when:** you run `make sync`, and `SELECT * FROM fact_delivery_daily ORDER BY snapshot_date DESC LIMIT 5` shows numbers that **match the Grafana panel** for the same window. Run it twice — row counts don't double (upsert works).

> **Gotcha — dialect.** You execute the *original* panel SQL against DevLake (MySQL), so there's no dialect translation for the read. Only the **load** is Postgres-specific. Keep the two engines separate (`shared/db.py`) and never mix them.

---

## 8. Phase 3 — Tools + Agent: first end-to-end answer

**Goal:** the agent answers **one** real question from the Metrics Store, on the command line. This proves the whole reasoning path before any web/mobile layer.

**Design.** A **tool** is a plain Python function that runs one parameterised query and returns a **small** JSON dict. Type hints + the docstring *become* the schema the model sees, so write the docstring for the model, not for you. Every tool wraps its body in `try/except` and returns `{"error": ...}` so the agent can reason about failure instead of crashing.

> **Pattern — plain helper + `@tool` wrapper.** Put the SQL in a plain function (`_delivery(...)`) and expose it with a thin `@tool`. Then the Phase-7 `diagnose_project` tool can reuse the helpers directly instead of calling other tools.

**Steps**

1. **Build one tool** (`agent/tools.py`):
   ```python
   import sqlalchemy as sa
   from langchain_core.tools import tool
   from shared.db import store_engine        # Engine → Metrics Store

   def _q(sql, **b):
       with store_engine().connect() as c:
           return [dict(r) for r in c.execute(sa.text(sql), b).mappings()]

   def _delivery(project_key: str, period_days: int) -> dict:
       cur = _q("""SELECT round(avg(velocity),1) velocity, round(avg(cycle_time_hours),1) cycle_time_hours,
                          sum(pr_throughput) pr_throughput, round(avg(deploy_freq),2) deploy_freq,
                          sum(issues_done) issues_done, max(issues_open) issues_open, max(data_as_of) as_of
                   FROM fact_delivery_daily
                   WHERE project_key=:k AND snapshot_date > current_date - :d""",
                k=project_key, d=period_days)
       return cur[0] if cur and cur[0]["as_of"] is not None else {}

   @tool
   def resolve_project(name: str) -> dict:
       """Find the internal project_key for a project named in free text.
       Call this FIRST whenever the user mentions a project by name."""
       rows = _q("""SELECT project_key, name FROM dim_project
                    WHERE active AND (lower(name) LIKE :p OR lower(project_key) LIKE :p)""",
                 p=f"%{name.lower()}%")
       return {"matches": rows} if rows else {"error": f"No project matching '{name}'."}

   @tool
   def get_delivery_metrics(project_key: str, period_days: int = 14) -> dict:
       """Delivery health for a project over the last `period_days`, with the prior
       period for comparison: velocity, cycle time, PR throughput, deploy frequency,
       issues done/open. Includes an `as_of` timestamp."""
       try:
           cur = _delivery(project_key, period_days)
           if not cur:
               return {"error": f"No delivery data for {project_key}."}
           prev = _delivery(project_key, period_days * 2)   # rough prior baseline
           return {"project_key": project_key, "period_days": period_days,
                   "current": cur, "previous_baseline": prev}
       except Exception as e:
           return {"error": f"delivery query failed: {e.__class__.__name__}"}

   @tool
   def get_data_freshness() -> dict:
       """When the Metrics Store was last refreshed successfully. Use to caveat recency."""
       r = _q("SELECT max(finished_at) last_sync FROM meta_sync_run WHERE status='ok'")
       return {"last_sync": str(r[0]["last_sync"]) if r and r[0]["last_sync"] else None}
   ```
2. **Write the system prompt** (`agent/prompts.py`) — this is where "reasons properly / recovers / doesn't hallucinate / fair about people" is enforced:
   ```python
   SYSTEM = """You are the Executive Insight Agent. You answer questions from company
   leaders about project delivery, code health, and team signals.

   Operating rules:
   - Answer ONLY from the tools. Never guess a number. If tools return no data, say
     so plainly and stop — do not invent or estimate.
   - Plan first: decide which tool(s) the question needs. If a project is named in
     free text, call resolve_project to get its project_key before anything else.
   - For "why is X behind / slipping / underperforming", call diagnose_project and
     reason over the WHOLE bundle (delivery trend, quality trend, attendance gaps,
     per-person contribution dips) before concluding.
   - Report the number that matters AND its trend vs the previous period.
   - Team and individual figures are SIGNALS, not verdicts. Never accuse a person.
     Attribute changes to circumstances ("two of four engineers were on leave"),
     never to character. Stay factual and fair.
   - If a tool errors, retry once with different arguments; if it still fails, tell
     the user which part is unavailable and answer with what you have.
   - Note data recency (get_data_freshness) when it affects the answer.

   Style: short, plain language a busy executive reads in 20 seconds, then offer to
   go deeper."""
   ```
3. **Build the agent** (`agent/graph.py`):
   ```python
   from langchain_google_genai import ChatGoogleGenerativeAI
   from langgraph.prebuilt import create_react_agent
   from agent.prompts import SYSTEM
   from agent import tools as T
   from backend.config import settings

   TOOLS = [T.resolve_project, T.get_delivery_metrics, T.get_data_freshness]  # grows in P6/P7

   def build_agent(checkpointer):
       llm = ChatGoogleGenerativeAI(model=settings.GEMINI_MODEL, temperature=0, max_retries=2)
       return create_react_agent(model=llm, tools=TOOLS, prompt=SYSTEM, checkpointer=checkpointer)
   ```
   - `temperature=0` → deterministic, factual. `max_retries=2` → the model call itself backs off on transient 429/5xx (your first line of defence against free-tier limits).
4. **Prove it on the CLI** (`agent/run_cli.py`):
   ```python
   from langgraph.checkpoint.memory import InMemorySaver
   from agent.graph import build_agent
   agent = build_agent(InMemorySaver())
   cfg = {"configurable": {"thread_id": "cli"}}
   for chunk, _ in agent.stream(
       {"messages": [{"role": "user", "content": "How is Project ACME delivering lately?"}]},
       cfg, stream_mode="messages"):
       print(chunk.content, end="", flush=True)
   ```

**Done when:** the CLI prints a grounded answer that quotes the **real** numbers from your one table and names the trend. Then **break it on purpose** — point `STORE_DB_URL` at an empty DB — and confirm it says the data isn't available instead of fabricating. That negative test is as important as the positive one.

---

## 9. Phase 4 — Backend (FastAPI + streaming + memory)

**Goal:** the same agent, now behind an authenticated **streaming** HTTP endpoint, with conversations and memory persisted in Postgres.

**API contract (v1)**

| Method & path | Purpose | Body → returns |
|---|---|---|
| `POST /api/v1/auth/login` | leader sign-in | `{email,password}` → `{token}` |
| `POST /api/v1/conversations` | start a chat | `{title?}` → `{id}` |
| `GET /api/v1/conversations` | list mine | → `[{id,title,created_at}]` |
| `GET /api/v1/conversations/{id}/messages` | history | → `[{role,content,created_at}]` |
| `POST /api/v1/conversations/{id}/messages` | **ask (SSE stream)** | `{content}` → `text/event-stream` |

**SSE events:** `tool_call` `{name}` · `tool_result` `{name}` · `token` `{text}` · `done` `{}` · `error` `{message}`. The app renders `tool_call` as a "checking delivery data…" chip and appends `token`s to the bubble.

**Steps**

1. **Backend tables** (add to migrations):
   ```sql
   CREATE TABLE conversation (id text PRIMARY KEY, user_email text, title text, created_at timestamptz DEFAULT now());
   CREATE TABLE message (id bigserial PRIMARY KEY, conversation_id text REFERENCES conversation, role text, content text, created_at timestamptz DEFAULT now());
   CREATE TABLE audit_log (id bigserial PRIMARY KEY, user_email text, conversation_id text, question text, tools_used text[], created_at timestamptz DEFAULT now());
   -- PostgresSaver builds its own checkpoint_* tables via .setup()
   ```
2. **Auth** (`backend/auth.py`): issue a JWT on login, verify on every request, and check the subject against `LEADER_EMAILS`.
   ```python
   import jwt, time
   from fastapi import Header, HTTPException
   from backend.config import settings

   def issue(email): return jwt.encode(
       {"sub": email, "exp": int(time.time()) + settings.jwt_ttl_min*60},
       settings.jwt_secret, algorithm="HS256")

   def current_leader(authorization: str = Header(...)):
       try:
           claims = jwt.decode(authorization.split(" ",1)[1], settings.jwt_secret, algorithms=["HS256"])
       except Exception:
           raise HTTPException(401, "invalid token")
       if claims["sub"] not in settings.leader_emails:
           raise HTTPException(403, "not authorised")
       return {"email": claims["sub"]}
   ```
3. **Persistent memory.** At startup, create an **async** Postgres checkpointer once and reuse it. `thread_id = conversation_id` is what makes follow-up questions remember context.
   ```python
   from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
   # lifespan startup:
   cp_cm = AsyncPostgresSaver.from_conn_string(settings.store_db_url)
   checkpointer = await cp_cm.__aenter__()
   await checkpointer.setup()          # creates checkpoint tables (idempotent)
   ```
4. **The streaming endpoint** (`backend/chat.py`) using `astream_events` v2:
   ```python
   import json
   from fastapi import APIRouter, Depends
   from fastapi.responses import StreamingResponse
   from agent.graph import build_agent

   router = APIRouter()
   def sse(ev, data): return f"event: {ev}\ndata: {json.dumps(data)}\n\n"

   @router.post("/conversations/{cid}/messages")
   async def ask(cid: str, body: dict, user=Depends(current_leader)):
       agent = build_agent(app.state.checkpointer)
       q = body["content"]
       await store.append(cid, "user", q)
       cfg = {"configurable": {"thread_id": cid}}

       async def gen():
           text, tools = [], []
           try:
               async for ev in agent.astream_events(
                       {"messages": [{"role": "user", "content": q}]}, cfg, version="v2"):
                   e = ev["event"]
                   if e == "on_tool_start":  tools.append(ev["name"]); yield sse("tool_call", {"name": ev["name"]})
                   elif e == "on_tool_end":  yield sse("tool_result", {"name": ev["name"]})
                   elif e == "on_chat_model_stream":
                       tok = ev["data"]["chunk"].content
                       if tok: text.append(tok); yield sse("token", {"text": tok})
               yield sse("done", {})
           except Exception as ex:
               yield sse("error", {"message": ex.__class__.__name__})
           finally:
               await store.append(cid, "assistant", "".join(text))
               await store.audit(user["email"], cid, q, tools)
       return StreamingResponse(gen(), media_type="text/event-stream")
   ```

**Done when:** `curl -N` against the endpoint streams `tool_call` then `token` frames and a `done`; asking a **follow-up** in the same `conversation_id` (e.g. "and last month?") answers with context from the first turn — proving memory works.

---

## 10. Phase 5 — Mobile app (Expo / React Native)

**Goal:** on an Android device/emulator, a leader logs in, asks a question, and watches the answer stream in.

**Design.** Three screens with `expo-router`: **Login → Conversations → Chat**. Token in `expo-secure-store`. Server state via `@tanstack/react-query`. Consume SSE with **`expo/fetch` streaming** (Expo SDK 52+ supports POST + readable stream); if you're on an older SDK, expose a GET SSE variant and use `react-native-sse`.

**Steps**

1. `npx create-expo-app mobile -t` (blank + expo-router). Add `expo-secure-store`, `@tanstack/react-query`.
2. **SSE client** (`mobile/lib/api.ts`):
   ```ts
   import { fetch } from "expo/fetch";
   export async function streamMessage(base: string, token: string, cid: string,
       content: string, on: (ev: string, data: any) => void) {
     const res = await fetch(`${base}/conversations/${cid}/messages`, {
       method: "POST",
       headers: { "Content-Type": "application/json", Authorization: `Bearer ${token}` },
       body: JSON.stringify({ content }),
     });
     const reader = res.body!.getReader();
     const dec = new TextDecoder();
     let buf = "";
     while (true) {
       const { value, done } = await reader.read();
       if (done) break;
       buf += dec.decode(value, { stream: true });
       let i;
       while ((i = buf.indexOf("\n\n")) >= 0) {
         const frame = buf.slice(0, i); buf = buf.slice(i + 2);
         const ev = /event: (.*)/.exec(frame)?.[1] ?? "message";
         const data = JSON.parse(/data: (.*)/.exec(frame)?.[1] ?? "{}");
         on(ev, data);
       }
     }
   }
   ```
3. **Chat screen logic:** keep a `messages` array in state; on send, push the user bubble + an empty assistant bubble, then:
   ```ts
   streamMessage(BASE, token, cid, text, (ev, data) => {
     if (ev === "tool_call")  setStatus(`Checking ${pretty(data.name)}…`);
     if (ev === "token")      appendToLastAssistant(data.text);
     if (ev === "done")       setStatus(null);
     if (ev === "error")      setStatus("Something went wrong.");
   });
   ```
4. **Login screen:** POST `/auth/login`, store the token in secure-store, route to Conversations.

**Done when:** on an emulator you log in, type "How is Project ACME doing?", and see a "Checking delivery data…" chip followed by a streamed answer.

> ✅ **Vertical slice complete.** One KPI now flows DevLake → table → tool → agent → API → phone. Every integration boundary is proven. *Now* it is safe to scale out breadth and depth in parallel.

---

## 11. Phase 6 — Breadth: all KPIs + Ngage + identity

**Goal:** cover the KPI areas the SOW promised, add the HR data, and wire identities together.

**Steps**

1. **More panels → more facts.** For each remaining Grafana panel, add a `registry.yaml` entry mapping it to `fact_code_quality_daily`, `fact_contribution_daily`, or new delivery columns. The Phase-2 machinery already loops the registry — you are only adding config + occasionally a column.
2. **More tools** mirroring the facts: `get_code_health`, `get_throughput`, `get_team_performance`, `get_attendance`. Same helper + `@tool` pattern. Register them in `TOOLS`.
3. **Ngage integration** (`pipeline/ngage.py`): pull attendance + performance with `httpx` + `tenacity` retries; map to `fact_attendance_daily` / `fact_performance_period`; add as steps in `run_sync.py`.
   ```python
   import httpx
   from tenacity import retry, wait_exponential, stop_after_attempt

   @retry(wait=wait_exponential(max=30), stop=stop_after_attempt(4))
   def fetch_attendance(frm, to):
       r = httpx.get(f"{settings.ngage_base_url}/attendance",
                     params={"from": str(frm), "to": str(to)},
                     headers={"Authorization": f"Bearer {settings.ngage_token}"}, timeout=30)
       r.raise_for_status()
       return r.json()   # → normalise to attendance rows keyed by Ngage employee id
   ```
4. **Identity mapping** (the piece that unlocks the "why"). Build `identity_map` from GitHub/Jira logins → `employee_id`, primarily by matching **work email**; keep a hand-maintained `seeds/identity_overrides.csv` for the ones that don't match; and **flag unmapped activity** in a report rather than guessing. The transform step joins Git/Jira logins to `employee_id` via this table before loading `fact_contribution_daily`.

**Done when:** each new tool returns real numbers, attendance/performance tables populate nightly, and an "unmapped identities" report is empty or explicitly reviewed.

---

## 12. Phase 7 — Depth: the diagnose flow, recovery, memory, eval

**Goal:** the flagship "why" capability, robust failure handling, and a repeatable quality bar.

**Steps**

1. **`diagnose_project`** — one tool that assembles the whole evidence bundle so the model reasons over correlated signals in a single hop (cheaper on free-tier calls, and it can't "forget" to check attendance):
   ```python
   @tool
   def diagnose_project(project_key: str, period_days: int = 14) -> dict:
       """Evidence bundle to explain a project's performance: delivery + quality
       trends, attendance gaps on the team, and per-person contribution drop-offs.
       Use for 'why is X behind / slipping / underperforming'."""
       try:
           return {
             "project_key": project_key,
             "delivery":  _delivery(project_key, period_days),
             "quality":   _code_health(project_key, period_days),
             "attendance_gaps": _q("""
                 SELECT e.full_name, count(*) FILTER (WHERE a.status IN ('absent','leave')) AS days_out
                 FROM fact_attendance_daily a
                 JOIN dim_employee e USING (employee_id)
                 WHERE a.snapshot_date > current_date - :d
                   AND e.employee_id IN (SELECT DISTINCT employee_id FROM fact_contribution_daily
                                         WHERE project_key=:k AND snapshot_date > current_date - :d)
                 GROUP BY 1 HAVING count(*) FILTER (WHERE a.status IN ('absent','leave')) > 0
                 ORDER BY days_out DESC""", k=project_key, d=period_days),
             "contribution_dips": _q("""
                 WITH cur AS (SELECT employee_id, sum(commits+prs_merged) n FROM fact_contribution_daily
                              WHERE project_key=:k AND snapshot_date > current_date - :d GROUP BY 1),
                      prev AS (SELECT employee_id, sum(commits+prs_merged) n FROM fact_contribution_daily
                              WHERE project_key=:k AND snapshot_date BETWEEN current_date-2*:d AND current_date-:d GROUP BY 1)
                 SELECT e.full_name, prev.n AS was, cur.n AS now
                 FROM prev JOIN cur USING (employee_id) JOIN dim_employee e USING (employee_id)
                 WHERE cur.n < prev.n * 0.6 ORDER BY (prev.n-cur.n) DESC""", k=project_key, d=period_days),
             "as_of": _q("SELECT max(finished_at) t FROM meta_sync_run WHERE status='ok'")[0]["t"],
           }
       except Exception as e:
           return {"error": f"diagnose failed: {e.__class__.__name__}"}
   ```
   The prompt already tells the agent to reason over the bundle and to frame people as circumstances, not blame.
2. **Failure handling — three layers** (all already sketched; make them deliberate):
   - **Model call:** `max_retries` on `ChatGoogleGenerativeAI` handles transient 429/5xx.
   - **Tool body:** `try/except → {"error": ...}` lets the agent see a failure and route around it.
   - **Concurrency guard:** a process-wide `asyncio.Semaphore(GEMINI_MAX_CONCURRENCY)` around the agent run keeps you under the free-tier RPM even with several execs asking at once.
3. **Memory polish (optional):** for very long conversations, add a `pre_model_hook` that summarises older turns so you don't resend the whole history each call (saves tokens and latency).
4. **Eval harness** (`agent/eval/`): a fixed set of ~10–15 **golden questions** with the tools you expect used and the facts the answer must contain. Run the agent over them and assert. This is your regression gate before every change.
   ```python
   CASES = [
     {"q": "How is Project ACME delivering?",           "must_use": ["get_delivery_metrics"], "must_say": ["velocity"]},
     {"q": "Why is Project ACME behind this sprint?",   "must_use": ["diagnose_project"]},
     {"q": "Is anyone on ACME out this week?",          "must_use": ["get_attendance"]},
     {"q": "How's our code quality on ACME?",           "must_use": ["get_code_health"], "must_say": ["coverage"]},
     {"q": "What's the capital of France?",             "must_refuse": True},   # off-scope → no fabrication
   ]
   # For each: run agent, collect tool names + final text, assert must_use ⊆ used and must_say ⊆ text.
   ```

**Done when:** `make eval` passes, "why" questions return a fair, evidence-backed answer, and killing a tool mid-run yields a graceful partial answer rather than a stack trace.

---

## 13. Phase 8 — Harden & ship

**Goal:** production-ready v1, accepted by the sponsor.

**Steps / checklist**

- **Privacy redaction layer** ([§14.2](#142-data-privacy-non-negotiable)) — enforce it before any people-data reaches the model; flip `USE_VERTEX=true` for the sensitive path.
- **Response cache** — table keyed by `(normalised_question, data_as_of)`; short TTL. The same morning's repeated question shouldn't spend a model call.
- **Rate-limit guard** verified under a small load test (several concurrent execs).
- **Observability** — structured logs, the `meta_sync_run` dashboard/alert, health endpoints (`/healthz`, `/readyz`), optional LangSmith tracing.
- **"Data as of" surfaced** in the app header so no one mistakes yesterday's snapshot for live.
- **Security pass** — TLS everywhere, secrets in a manager (not `.env` in prod), DevLake creds read-only, Ngage token least-privilege, audit log reviewed.
- **Deploy** — `docker-compose` for a single VM (Postgres + backend + a `cron` container for the sync), or a K8s `Deployment` for the API + a `CronJob` for the sync. Ship the Android build as an APK / internal track.
- **Docs & runbook** — setup, "how to add a dashboard/panel", "how to add a tool", "what to do when the sync alerts".
- **UAT** — the ~10 golden questions with 2–3 execs; capture results; sponsor signs off.

**Done when:** the SOW's *"what done looks like"* table is all green.

---

## 14. Cross-cutting concerns

### 14.1 Cost & rate limits
Free-tier Flash is a few requests/minute and (on the free tier) may train on your prompts. Stay inside it and keep cost ~zero:
- **Model as config**, `temperature=0`, `max_retries=2` (exponential backoff on 429).
- **Concurrency semaphore** (`GEMINI_MAX_CONCURRENCY`) + a small queue.
- **Small tool outputs** (round numbers, no raw dumps) and a **concise system prompt** → fewer tokens per call.
- **Prefer `GEMINI_MODEL_LIGHT` (Flash-Lite)** for cheap/simple steps if you split routing from reasoning.
- **Response cache** on `(question, data_as_of)`; **context caching** for the static system prompt if you call `google-genai` directly.
- Because it's a **nightly batch + a handful of executives**, you will comfortably fit the free tier for the pilot.

### 14.2 Data privacy (non-negotiable)
Attendance and performance are sensitive, and the **free tier may use prompts for training** — unacceptable for raw people data.
- **Never send raw personal records to the model.** Tools return **aggregated, minimal** signals ("2 of 4 engineers on leave"), not per-person timesheets.
- For any genuinely sensitive path, set **`USE_VERTEX=true`** (Vertex AI / paid tier does **not** train on your data) — budget the small spend.
- Add a **redaction/allowlist step** between tools and the model, and keep access **leader-only** with the **audit log** on.
- Frame every people-signal as **circumstance, not character** (enforced in the prompt).

### 14.3 Security
JWT + leader allowlist; TLS; secrets in a manager in prod; DevLake creds **read-only on a replica**; Ngage token least-privilege; audit every question; the app talks only to your backend, never to DevLake/Ngage/Gemini directly.

### 14.4 Observability
Structure logs as JSON; record every sync in `meta_sync_run` and alert on `failed`; expose `/healthz` + `/readyz`; surface "data as of" to users; optionally enable LangSmith to trace the agent's tool calls while tuning.

### 14.5 Testing & eval
`pytest` unit tests for each tool's SQL against a seeded test DB; the **golden-question eval harness** ([§12](#12-phase-7--depth-the-diagnose-flow-recovery-memory-eval)) as the regression gate; a twice-run sync test proving idempotent upserts; the "empty DB" negative test proving the agent won't fabricate.

---

## 15. Build order at a glance

| Phase | You build | Key tools/libs | Done when | SOW week |
|---|---|---|---|---|
| **0** | Access + local Postgres + smoke tests | docker-compose, SQLAlchemy | all 4 boundaries connect | W1 |
| **1** | Metrics Store schema + seeds | SQL/Alembic | tables exist, dims seeded | W1 |
| **2** | Thin ETL: 1 panel → `fact_delivery_daily` | registry.yaml, extract/load, cron | numbers match Grafana; re-run is idempotent | W2 |
| **3** | 1 tool + agent, CLI answer | LangGraph `create_react_agent`, `langchain-google-genai` | grounded CLI answer; empty-DB test refuses | W3 |
| **4** | FastAPI + SSE + JWT + Postgres memory | FastAPI, `PostgresSaver` | curl streams; follow-up remembers context | W3 |
| **5** | Expo app: login → chat (streaming) | expo-router, `expo/fetch` | streamed answer on a device | W3 (thin) → W5 (full) |
| — | **▲ vertical slice demo — SOW milestone** | | | **end W3** |
| **6** | All panels + tools + Ngage + identity map | httpx, tenacity | all KPIs populate; identities mapped | W2/W6 |
| **7** | `diagnose_project`, recovery, memory, eval | asyncio.Semaphore, pytest | `make eval` green; graceful failures | W4 |
| **8** | Privacy, cache, security, deploy, UAT, docs | Docker/K8s, secret manager | SOW "done" table all green | W6 |

---

### One-paragraph summary for the team

Build a **thin vertical slice first**: one Grafana panel's SQL synced nightly into one Postgres table (Phase 2), one tool over it, and a LangGraph + Gemini agent that answers one real question on the CLI (Phase 3), then behind a streaming FastAPI endpoint with Postgres-backed memory (Phase 4), then in an Expo app on a phone (Phase 5). That proves every boundary. **Then** add the other KPIs, Ngage, and identity mapping (Phase 6), the flagship `diagnose_project` "why" flow with proper failure recovery and an eval gate (Phase 7), and finally privacy, security, deployment, and UAT (Phase 8). Keep the agent reading **only** the Metrics Store, keep everything that changes in **config**, and treat people-data as **radioactive**.
