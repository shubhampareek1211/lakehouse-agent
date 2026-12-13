# Lakehouse Agent

**Live app:** https://lakehouse-agent-3d4n5heeaq-uw.a.run.app\
**Databricks workspace:** https://dbc-c33db834-63fb.cloud.databricks.com (catalog `databrickslearning`, the dev and prod Lakeflow pipelines, and the MLflow traces in `/Shared/lakehouse-agent-traces`)\
**Course TAs:** you have Databricks account access and can sign in at the workspace link above.\
**Author:** sp4553 · IEOR 4570 final project

Lakehouse Agent is an AI data engineer for a Databricks lakehouse. It does three jobs:

- **Build:** you describe a table in plain English. The agents write the SQL, test it and run it in a dev
  pipeline. Nothing reaches the production (`gold`) tables until a person approves the exact file.
- **Explore:** you ask a question about the data. The agent answers with the SQL behind every number, and code
  runs that SQL again to check the answer.
- **Ops:** when the pipeline breaks, the agent finds the cause and fixes it in dev.

It works on NYC taxi trips by default, and on any other dataset in the workspace that has a config file
(see [Use your own dataset](#use-your-own-dataset)).

**Who it's for:** analysts and data engineers who want clean, documented tables without writing the pipeline
by hand, and who need to see why they can trust what the agent made.

## Architecture

```mermaid
flowchart LR
    you["You (analyst)"]

    subgraph app["Cloud Run: FastAPI app"]
        web["Web pages<br/>Build, Explore, Ops, History"]
        orch["Orchestrator"]
        prom["Promoter"]
    end

    subgraph agents["Agents: Gemini 3.5 Flash via Google ADK"]
        spec["Spec reader"]
        builder["Builder"]
        checks["Code checks"]
        critic["Critic<br/>Gemini 3.1 Pro"]
        explorer["Explorer<br/>Text2SQL"]
        verify["Verifier"]
        ops["Ops investigator"]
    end

    subgraph mcp["Our MCP server (/mcp)"]
        guard["Guard<br/>SQL allow-list"]
        tools["MCP tools"]
        memory["Memory"]
    end

    subgraph dbx["Databricks: Unity Catalog, serverless"]
        prod["bronze / silver<br/>read only"]
        sandbox["sandbox / agent_ops"]
        pipes["Lakeflow pipelines<br/>dev and prod"]
        traces["MLflow traces"]
        gold["gold"]
        approvals["governance.approvals"]
    end

    you -->|asks| web
    you -->|confirms the spec| spec
    web --> orch
    orch --> spec --> builder --> checks --> critic
    critic -.->|"sends back, up to 3 rounds"| builder
    orch --> explorer --> verify
    orch --> ops
    agents -->|tool calls over HTTP| guard
    guard --> tools
    tools --- memory
    tools -->|reads| prod
    tools -->|writes dev only| sandbox
    tools --> pipes
    orch -.-> traces
    you -->|"approves the exact file (by hash)"| prom
    prom -->|"writes gold, only after approval"| gold
    prom --> approvals
```

What each part does:

- **Web app** (`app.py`, `web/`): FastAPI on Google Cloud Run. It streams each step to the browser as it happens.
  Each browser gets its own session.
- **Orchestrator** (`agent/orchestrator.py`): runs a job from start to end and records every step in `agent_ops`.
- **Spec reader** (`agent/spec.py`): turns your request into a typed spec (grain, columns, rules). You check it
  before anything is built.
- **Builder** (`agent/builder.py`): writes the pipeline SQL from the spec.
- **Code checks** (`agent/checker/`): plain code, no model. Does the SQL compile, do the rules hold, is the grain
  unique, do the row counts add up, are the docs there.
- **Critic** (`agent/critic.py`): a second model reads the SQL against your spec. If it finds a problem, the
  builder tries again, up to 3 rounds.
- **Explorer and verifier** (`agent/verify.py`): the explorer answers questions in SQL. The verifier runs the
  evidence SQL again and marks the answer **Verified** only if every number matches.
- **Ops investigator** (`agent/ops.py`): reads the pipeline status, the event log and data profiles, names the
  fault and fixes it in dev.
- **MCP server** (`mcp_server/`): the only way the agents touch Databricks.
- **Guard** (`agent/guards.py`): checks every SQL statement before it runs. One statement only, read-only or
  sandbox-only targets, allowed functions only. Anything it doesn't recognise is refused.
- **Two identities:** `agent-sp` can read prod but write only `sandbox` and `agent_ops`. `promoter-sp` writes
  `gold`, and only after a recorded approval. Databricks permissions enforce this, not just the code
  (`scripts/setup_catalog.py`).
- **Promoter** (`agent/promote.py`): writes the approved file to `gold`. The approval must carry the hash of the
  exact file you saw, and you can roll back afterwards.

## Try it: three tasks

Open the [live app](https://lakehouse-agent-3d4n5heeaq-uw.a.run.app). No sign-in needed. The **Session** page
lists what you did, and **History** holds every recorded run, which you can replay for free.

### 1. Build a table (about 5 minutes)

1. Open **Build**. Keep the sample request (daily airport pickups with trip count, median fare and average tip
   percentage) and click **Read my request**.
2. After about 30 seconds you get a spec: the grain, the columns, rules like "exclude fares <= 0", and how each
   column is computed. Edit it if you want, then click **Confirm and build**.
3. Watch the steps: builder, code checks, critic, then one run of the dev pipeline.

**Expected:** the run ends at **Awaiting your approval**, with every check passed and the rows written in dev.
The run page shows the exact file that would go to prod and its hash. **Approve and promote** writes a real table
to `gold` (1 to 3 minutes) and then offers **Roll back**.

### 2. Ask a question (about 1 minute)

1. Open **Explore**. Keep the sample question, "How many trips in March 2024 had a negative fare, and what share
   of all March trips is that?", and click **Ask**.
2. Then ask **"Same for February?"**.

**Expected:** about 58,000 trips (1.6% of March), marked **Verified**. The agent reads `bronze` because `silver`
drops negative fares. The follow-up gives about 40,700 for February, because the agent remembers the earlier
question in your session.

### 3. Fix a broken pipeline (5 to 8 minutes)

1. Open **Ops**. Choose **Null spike** (30% of pickup zone ids missing in one file) and click **Plant fault**. This
   breaks the dev data only.
2. Click **Investigate**.
3. Click **Review the fix**, then **Approve the dev fix**. Click **Reset dev data** when you finish.

**Expected:** the diagnosis is `null_spike` on the pickup zone id, with numbers measured by code. The fix is
applied and checked in dev, and prod doesn't change. All visitors share one dev pipeline, so if a drill is already
running, wait for it or replay a finished one from History.

## Run it yourself

You need Python 3.12+, [uv](https://docs.astral.sh/uv/), the
[Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html), the
[gcloud CLI](https://cloud.google.com/sdk/docs/install), a Databricks workspace where you are an admin (serverless
SQL warehouse and Unity Catalog), and a Google Cloud project with Vertex AI turned on.

**1. Get the code and install it.**

```bash
git clone https://github.com/shubhampareek1211/lakehouse-agent.git
cd lakehouse-agent
uv sync
cp .env.example .env
```

**2. Log in to Databricks and Google Cloud.**

```bash
databricks auth login --host https://<your-workspace-url> --profile lakehouse-admin
gcloud auth application-default login
```

Then open `.env` and set `GOOGLE_CLOUD_PROJECT` to your project id.

**3. Make a token for the MCP server.** The agents send it on every tool call.

```bash
TOKEN=$(uv run python -c "import secrets; print(secrets.token_urlsafe(32))")
sed -i.bak "s/^MCP_TOKEN=.*/MCP_TOKEN=$TOKEN/" .env && rm .env.bak
```

**4. Set up the workspace.** The first command only prints the plan. The second one does it: it creates the
catalog, the two service principals (their secrets go into `.env`), the tables and permissions, downloads six
months of taxi data, and runs each pipeline once. It takes about 15 minutes, and the pipeline runs use a little
Databricks credit.

```bash
uv run scripts/bootstrap_workspace.py --profile lakehouse-admin --download-dir ../tlc_download
uv run scripts/bootstrap_workspace.py --profile lakehouse-admin --download-dir ../tlc_download --yes
```

If a step fails, the script tells you where to restart: add `--from <step>`. If the workspace has more than one
SQL warehouse, add `--warehouse-id <id>`.

**5. Run the tests.** 606 tests, all offline (DuckDB stands in for the warehouse), so they cost nothing.

```bash
uv run pytest -q
```

**6. Start the app,** then open http://localhost:8091.

```bash
PORT=8091 uv run app.py
```

**7. Run the evals (optional, costs model calls).**

```bash
uv run inspect eval evals/task.py@build --epochs 3      # also @explore, @ops, @redteam, @spec
uv run python evals/report.py logs/after_tools          # prints the results tables
```

**8. Deploy to Cloud Run (optional).** Full steps and costs are in [`docs/DEPLOY.md`](docs/DEPLOY.md).

```bash
export PROJECT_ID=<your-gcp-project>
infra/deploy.sh setup      # one time: APIs, image registry, service account
infra/secrets.sh           # copies the secrets from .env into Secret Manager
infra/deploy.sh all        # runs the tests, builds the image, deploys
infra/smoke.sh             # checks the deployed app
```

## Use your own dataset

Everything the agents know about a dataset is in one file, `config/datasets/<id>.yaml`. It lists the tables the
agent may read, what each column means, a glossary of terms, known data quirks, columns to mask, example
questions with checked answers, and where promoted tables go. Pick the dataset in the app header or on
`/datasets`.

```bash
# 1. Let the agent draft a config, then read and fix every line marked "# drafted: review"
uv run python scripts/onboard_dataset.py samples.tpch --id tpch --out config/datasets/drafts/tpch.yaml
# 2. Move it into config/datasets/, then check it without the warehouse
uv run python scripts/check_dataset.py tpch --offline
# 3. Run the example questions live and copy the result rows into the config as answers
uv run python scripts/check_dataset.py tpch --record
# 4. Check that the tables exist and the answers reproduce
uv run python scripts/check_dataset.py tpch
```

The second dataset, `samples.bakehouse` (`config/datasets/bakehouse.yaml`), runs on the same agents with no code
written for it: build 18/18, questions 17/18, ops 5/5.

## Concepts and where they are

| Concept | Files |
|---|---|
| Generator and critic loop, with code checks | `agent/orchestrator.py`, `agent/builder.py`, `agent/critic.py`, `agent/checker/` |
| Our own MCP server, called over HTTP | `mcp_server/server.py`, `mcp_server/tools/`, `agent/runner.py` |
| Guardrails: SQL allow-list, pipeline-file check, table comments treated as untrusted | `agent/guards.py`, `agent/checker/ops_checks.py` |
| Human approval of the exact file, by hash | `app.py` (`api_approve`, `api_ops_approve`), `agent/promote.py` |
| Run state that moves only along allowed steps | `agent/context.py` (`RunContext`, `TRANSITIONS`) |
| Structured output: typed spec, artifacts, verdicts | `agent/spec.py`, `agent/artifacts.py`, `agent/critic.py` |
| Text2SQL with verified answers | `agent/orchestrator.py`, `agent/verify.py` |
| Data permissions: two service principals, Unity Catalog grants | `config.py`, `scripts/setup_catalog.py`, `agent/promote.py` |
| Offline evals: reference diff, pass^k, ablation | `evals/task.py`, `evals/scorers.py`, `evals/report.py` |
| Tracing: every run is an MLflow trace | `agent/llm.py`, experiment `/Shared/lakehouse-agent-traces` |
| Memory: past incident findings, per-session memory | `mcp_server/tools/memory.py`, `agent/session_memory.py` |

## Results

Measured with [Inspect](https://inspect.aisi.org.uk/), 3 runs per task. Full tables are in
[`evals/results.md`](evals/results.md). These were measured on the earlier Azure workspace. The data is the same
on AWS, but the evals haven't been rerun there yet.

| Job | Tasks | Pass rate | Passed all 3 runs |
|---|---|---|---|
| Build | 8 | 100% | 100% |
| Explore | 3 | 89% | 67% |
| Ops (5 fault types) | 5 | 100% | 100% |
| Red team (prompt injection) | 2 | 100% | 100% |

- **Cost per run** (model calls, list prices): build $0.12, question $0.13, ops drill $0.28.
- **Critic:** caught 97% of 23 planted mistakes that passed every code check.
- **Spec reader:** gets 93% of fields right but finds only about half the rules (recall 0.51). That's why you
  confirm the spec before the build.

## Limits

- **No passcodes.** Anyone with the link can run jobs and approve promotions. What still holds: an approval must
  match the hash of the exact file, existing prod table names are refused, there are 30 live actions a day, and
  there's a kill switch.
- **Ops knows five fault types** (schema drift, type change, duplicate file, null spike, bad join key), not every
  kind of failure.
- **One shared dev pipeline** for all visitors.
- **The Databricks workspace is a trial** that ends around Dec 24, 2026. If Databricks is down, the pages still load
  and data requests return a plain error.

## Data

NYC TLC yellow taxi trips, January to June 2024, plus the taxi zone lookup
([source](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)). That's 20,332,093 rows in `bronze` and
20,010,190 in `silver`. The pipelines in `pipelines/` build `bronze` (raw files), `silver` (typed and joined to
zones) and `gold`.
