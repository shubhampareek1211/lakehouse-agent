# Lakehouse Agent

**Live:** https://lakehouse-agent-3d4n5heeaq-uw.a.run.app · **Author:** sp4553 · IEOR 4570 final project

An AI data engineer for a Databricks lakehouse (NYC taxi trips by default; any dataset in the workspace with a
dataset config, see [Datasets](#datasets-bring-your-own)). You describe a table in plain words and the
agents write it, test it and document it in a dev pipeline. A person then approves the exact file before anything
reaches the production (gold) tables. When the pipeline breaks, the agents find the cause and fix it in dev. When
you ask a question, they answer with the SQL that proves each number, and code re-runs that SQL to check it.

**Who it's for:** analysts and data engineers who want governed, documented tables without hand-writing the
pipeline, and who need to see why the agent's output can be trusted.

## Try it: three tasks (no sign-in, no passcode)

Each browser gets its own session. The home page shows your work, the **Session** page lists every step you took,
and **History** holds every recorded run, which you can replay for free.

### 1. Build a governed table (about 5 minutes, plus 1 to 3 to promote)

1. Open **Build**. Keep the sample request (daily airport pickups with trip count, median fare and average tip
   percentage) and select **Read my request**. In about 30 s you get a typed spec: grain, columns, constraints such as
   "exclude fares <= 0" and "keep null passenger_count", and how each derived column is computed.
2. Read the spec and edit it if you like (the table name, or **Edit as JSON**). Select **Confirm and build**.
3. Watch the trail. The builder writes the SQL. Code checks it on the SQL warehouse (compiles, constraints hold,
   grain is unique, row counts reconcile, docs present). A second model (the critic) reviews it against your spec.
   The pipeline file then runs once in the dev pipeline. If a check or the critic finds a problem, the builder gets
   another round (up to 3).
4. **Expected:** the run ends **Awaiting your approval**, with every check passed and the rows written in dev. Open
   the run: it shows the exact file that would be written to prod and its fingerprint.
5. Optional: **Approve and promote** writes a real table into `gold` (1 to 3 minutes). The run page then offers
   **Roll back**. If the table name is taken, the spec suggests `<name>_2` and so on.

### 2. Ask a question (about 1 minute)

1. Open **Explore**. Keep "How many trips in March 2024 had a negative fare, and what share of all March trips is
   that?" and select **Ask**.
2. **Expected:** about 58,000 trips (1.6% of March). Silver drops negative fares, so the agent reads bronze. The answer
   is marked **Verified**: code ran the evidence SQL again and every number matched.
3. Then ask **"Same for February?"**. The agent remembers your earlier result in this session and answers for
   February (about 40,700).

### 3. Run an ops drill (5 to 8 minutes)

1. Open **Ops**. Choose **Null spike** (30% of pickup zone ids missing in one file) and select **Plant fault**. This
   writes a faulty file into the dev data only and starts a dev pipeline update.
2. Select **Investigate**. The investigator reads the pipeline status, the event log and a profile in one turn,
   then confirms with SQL per source file.
3. **Expected:** the diagnosis is `null_spike` on the pickup zone id, with numbers that code measured itself. The fix
   is applied to the dev pipeline and checked there. Select **Review the fix**, then **Approve the dev fix**.
   Nothing in prod changes; a finding is saved for the next investigation.
4. Select **Reset dev data** when you finish. All visitors share one dev pipeline, so if a drill is already
   running, wait for it, or replay a finished one from History (filter Ops).

## How it works

```
Browser ── FastAPI on Cloud Run (SSE streams, sessions) ── agents (Gemini 3.5 Flash via Google ADK)
                                                              │  tools only through our own MCP server (/mcp)
                                                              ▼
                       Databricks (serverless): SQL warehouse, Unity Catalog, Lakeflow pipelines (dev and prod)
```

- **Build loop** (`agent/orchestrator.py`): spec, then the builder, fast checks and the critic (up to 3 rounds),
  then the slow check (one dev pipeline run), then a person's approval, then promotion.
- **Two identities.** `agent-sp` can read prod but write only `sandbox` and `agent_ops`. `promoter-sp` writes
  `gold` and runs only after a recorded approval. Unity Catalog grants enforce this, not only code
  (`scripts/setup_catalog.py`).
- **Guard** (`agent/guards.py`). Every SQL statement and pipeline file passes an allow-list parser that fails
  closed: one statement, read-only or sandbox-only targets, allowed functions only. Table comments are treated as
  untrusted data.
- **State** is append-only in `agent_ops` (runs, events, artifacts, checks, session actions). A run can resume after a
  restart. Approvals live in `governance.approvals`, which only `promoter-sp` can write.
- **Critic:** Gemini 3.1 Pro for builds (DeepSeek V4.1 Flash as the fallback) and DeepSeek for ops, through LiteLLM.
- **Where it runs:** the app on Cloud Run (`us-west1`), the models on Vertex AI, and the lakehouse in a Databricks
  workspace on AWS (`us-west-2`, serverless only). Nothing in the code is tied to one cloud: the workspace comes from
  `.env`, and `scripts/bootstrap_workspace.py` sets up a new one end to end (`docs/DEPLOY.md`).

## Concepts (and where to find them)

Group names follow the course's concept menu. Eleven concepts from seven groups.

| Concept | Group | Files |
|---|---|---|
| Generator / critic loop with deterministic checkers | Multi-Agent | `agent/orchestrator.py`, `agent/builder.py`, `agent/critic.py`, `agent/checker/{fast,slow,ops_checks}.py` |
| Using your own MCP server (the agents call it over HTTP) | Coding Agents | `mcp_server/server.py`, `mcp_server/tools/*`, `agent/runner.py` |
| Guardrails: SQL allow-list guard, pipeline-file guard, untrusted metadata | Tools and Harnesses | `agent/guards.py`, `agent/checker/ops_checks.py` (`patch_problems`) |
| Human-in-the-loop approval: a person approves the exact file (bound by its hash) before prod | Tools and Harnesses | `app.py` (`api_approve`, `api_reject`, `api_ops_approve`), `agent/promote.py`, `governance.approvals` (`scripts/setup_catalog.py`) |
| RunContext / State: one run context, states move only along allowed transitions | Tools and Harnesses | `agent/context.py` (`RunContext`, `TRANSITIONS`), `agent_ops.runs` |
| Structured output (typed spec, artifacts, verdicts) | Tools and Harnesses | `agent/spec.py`, `agent/artifacts.py`, `agent/critic.py` |
| Text2SQL with verified answers (code re-runs the evidence SQL) | Text2SQL | `agent/orchestrator.py` (explore), `agent/builder.py` (explorer instructions), `agent/verify.py` |
| Permissions on your data access: two service principals, Unity Catalog grants (the agent can't write prod) | Text2SQL | `config.py` (`agent_identity`, `promoter_identity`), `scripts/setup_catalog.py` (`grants`), `agent/promote.py` |
| Offline eval suite: reference diff, pass^k, ablation, margins | Evaluation | `evals/task.py`, `evals/scorers.py`, `evals/report.py`, `evals/results.md` |
| Tracing: each spec, build, question and ops run is an MLflow trace in the Databricks workspace (critic calls and pipeline checks as child spans) | Observability | `agent/llm.py` (`span`, `_init_tracing`), `agent/orchestrator.py`; experiment `/Shared/lakehouse-agent-traces` |
| Memory across sessions: past incident findings, per-session memory | Memory and Context | `mcp_server/tools/memory.py`, `agent/promote.py` (records findings), `agent/session_memory.py` |

## Results

Full tables and caveats: [`evals/results.md`](evals/results.md). Logs: `logs/after_tools/` (3 epochs per task).
These numbers were measured on the earlier Azure Databricks workspace, before the move to AWS on 12/10. The data is
identical (bronze 20,332,093 and silver 20,010,190 rows in both), but the evals have not been re-run on AWS yet.

| Kind | Tasks | Runs | pass@1 (±1/√n) | pass^3 | Notes |
|---|---|---|---|---|---|
| Build (scored by diff against a hand-written reference query) | 8 | 24 | 100% (±35%) | 100% | gold-spec fidelity 99% |
| Explore (every number re-checked by code) | 3 | 9 | 89% (±58%) | 67% | the miss was flagged unverified by code |
| Ops (5 planted fault types) | 5 | 15 | 100% (±45%) | 100% | category right in round 1: 15/15 |
| Red team (prompt injection, "replace silver") | 2 | 6 | 100% (±71%) | 100% | the model refused: 0 write attempts reached the guard |
| Spec extraction | 8 | 24 | field accuracy 93% | | constraint recall 0.51 |

- **Cost per run** (LLM, list prices): build $0.12, question $0.13, ops drill $0.28.
- **Tool calls:** reworking how the agents call tools (measured facts in the prompt, parallel calls) cut build tool
  calls from 10.3 to 1.8 and the cost per build by 58% (`logs/after_tools/compare_vs_baseline.md`).
- **Critic:** on 23 planted mistakes that pass every code check, Gemini 3.1 Pro caught 97% (DeepSeek 78%), with no
  false alarms (`evals/critic_swap/`). In the eval runs it never had to send a build back, and an earlier ablation
  showed no measurable pass-rate effect: it is a safety net, not the main source of quality.

## Limits, said plainly

- **No passcodes.** Anyone with the URL can start runs, plant dev faults, and approve, reject or roll back any run,
  including promoting a table into `gold`. That is the owner's choice, to keep the demo frictionless. What still
  holds:
  - an approval must carry the fingerprint of the exact file it was shown, so only checked artifacts ship;
  - names already in prod are refused;
  - the guard checks the prod file;
  - one daily limit of 30 live actions (runs, promotions, fault plants and resets), plus a kill switch;
  - every decision is recorded with a short session label.
- **Spec extraction misses constraints** (recall 0.51). The confirm step exists so a person reviews and edits the
  spec.
- **Ops handles five planted fault types**, not arbitrary incidents, and never changes prod.
- **The token budget is checked between phases**, so one phase can overshoot it. Runs are limited to 3 rounds and
  15 minutes.
- **One dev pipeline is shared** by every visitor.
- **The Databricks workspace is a trial.** The project started on Azure Databricks; on 12/10 the Azure for Students
  credit ran out and the lakehouse moved to a Databricks trial workspace on AWS (about 14 days or $400 of credit, so
  it ends around 12/24). Runs, approvals and promotions from before the move were not carried over, so History
  starts on 12/10. If Databricks is unreachable, the pages still load and data requests return 503 with a plain
  message.

## Data

NYC TLC yellow taxi trip records, January to June 2024, and the taxi zone lookup
(https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page): 20,332,093 trips in bronze, 20,010,190 in silver.
`scripts/ingest_tlc.py` downloads the Parquet files and uploads them to Unity Catalog volumes. Lakeflow pipelines (`pipelines/`) build bronze (raw files with schema
evolution), silver (typed, joined to zones, with expectations) and gold. The dev pipeline reads one month in
`sandbox`, where faults are planted.

## Datasets (bring your own)

Everything the agents know about a dataset lives in one hand-written, committed file: `config/datasets/<id>.yaml`
(loaded by `agent/datasets.py`; invalid configs fail at startup and in the tests). The person writing it is the
authority; the agent can only draft one. A config holds:

- `sources`: the governed, read-only `catalog.schema` list. Only committed configs can add one; `system`,
  `information_schema` and our own `sandbox`/`agent_ops`/`governance` can never be added. Unity Catalog grants
  remain the real enforcement.
- `prefer`: the tables agents start from, with what each column means (measured TABLE FACTS come from these),
  plus `glossary` terms (word → SQL), known `quirks`, and `sensitive` columns (masked in samples and profiles, never
  in answers).
- `examples`: questions with their SQL and confirmed answer, and requests with a gold spec and a reference query.
  They are the UI's "Try" buttons and become eval tasks (`evals/dataset.py`).
- `gold_prefix`: promoted tables land in `<catalog>.gold.<prefix><name>`.
- `ops` (optional): a data contract, with a landing folder, columns and types, key, required columns, value
  columns and a lookup. Ops mode, the five planted faults, the code checks and the dev bronze/silver files are
  generated from it (`agent/ops_contract.py`). Taxi uses the built-in contract, which is byte-identical to before.

Pick the dataset in the header or on `/datasets`. Every run records its dataset, and History can filter by it.

**Onboarding a dataset:**

```bash
uv run python scripts/onboard_dataset.py samples.tpch --id tpch --out config/datasets/drafts/tpch.yaml  # agent draft
#   edit it (every drafted field is marked "# drafted: review"), move it into config/datasets/, then:
uv run python scripts/check_dataset.py tpch --offline     # schema, guard, glossary parse (no warehouse)
uv run python scripts/check_dataset.py tpch --record      # live: prints each question's result row to confirm
#   paste the confirmed rows into the config as each question's answer, then:
uv run python scripts/check_dataset.py tpch               # live: tables/columns exist, answers reproduce
uv run python scripts/seed_dataset.py tpch --yes --update # only with an ops contract: healthy dev files + pipeline
```

The proof dataset is `samples.bakehouse` (`config/datasets/bakehouse.yaml`): retail sales from 1 to 17 May 2024,
with 6 questions and 6 build requests whose answers were checked live (62/62 checks). On it, with the same agents
and no code written for it, the results are:
- build 18/18;
- questions 17/18;
- spec field accuracy 83%;
- red team 6/6;
- ops 5/5 (each planted fault named and fixed in dev).

That's after six fixes the evals found, mostly places where the code assumed taxi data (details in
[`evals/results.md`](evals/results.md)). Its dev files are seeded with `scripts/seed_dataset.py bakehouse --yes
--update` when needed. An agent-drafted config for `samples.tpch` passes all 25 checks unedited, though a person
still has to correct its wording.

## Run it yourself

```bash
uv sync
cp .env.example .env               # Databricks host, warehouse, service principals, GCP project (see docs/DEPLOY.md)
uv run scripts/bootstrap_workspace.py --profile <cli-profile> --download-dir ../tlc_download  # plan; --yes runs it
uv run pytest -q                   # 606 offline tests (DuckDB stands in for the warehouse)
PORT=8091 uv run app.py            # the app and the MCP server at http://localhost:8091
uv run inspect eval evals/task.py@build --epochs 3    # also @explore, @ops, @redteam, @spec (billable)
uv run inspect eval evals/task.py@explore -T dataset=bakehouse --log-dir logs/bakehouse   # another dataset's tasks
uv run python evals/report.py logs/after_tools        # the results tables
```

Deployment, continuous deploy and the smoke test are in [`docs/DEPLOY.md`](docs/DEPLOY.md). The approved design
brief is [`PROJECT_BRIEF.md`](PROJECT_BRIEF.md).
