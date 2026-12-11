# Deploy: Cloud Run + continuous deploy from GitHub

Lakehouse Agent runs as one Cloud Run service (`lakehouse-agent`). The service serves the web app, the API and the
MCP server at `/mcp`. Pushes to `main` redeploy it through a Cloud Build trigger. The LLMs are on Vertex AI (Gemini
via ADK, DeepSeek MaaS via LiteLLM), called as the service's runtime service account. Databricks is reached with the
agent and promoter service principals, whose secrets live in Secret Manager. The Databricks workspace is a setting,
not code: since 12/10 it is a serverless workspace on AWS (`us-west-2`); before that it was on Azure (see
[Moving to a new Databricks workspace](#moving-to-a-new-databricks-workspace)).

Everything lives in `infra/`:

| File | What it does |
|------|--------------|
| `infra/Dockerfile` | Image: Python 3.12 + uv, runtime dependencies only. Copies app.py, config.py, agent/, mcp_server/, web/, config/, pipelines/. Runs as a non-root user. |
| `.dockerignore`, `infra/.gcloudignore` | Keep `.env`, `.git`, `.venv`, `.claude/` (worktrees) and caches out of the Docker context and out of the Cloud Build upload. |
| `cloudbuild.yaml` | Runs the offline tests and builds the image in parallel. Pushes only if both pass, then (CD only) runs `gcloud run services update --image`. |
| `infra/common.sh` | Shared names and the .env key classification (secret / plain / local-only). Every gcloud call passes `--project`. |
| `infra/deploy.sh` | `setup` (APIs, Artifact Registry, runtime SA), `build`, `deploy`, `repoint`, `all`, `url`, `revisions`, `rollback`, `latest`. |
| `infra/secrets.sh` | Creates or updates Secret Manager secrets from `.env` without printing them, and grants the runtime SA access. |
| `infra/cd.sh` | One-time continuous-deploy setup: build SA, GitHub connection, repo link, trigger. |
| `infra/smoke.sh` | Post-deploy checks. Exit code = number of failures. |
| `infra/check_image.py` | Offline check that the image ships every runtime import and data file. |

All scripts accept `DRY_RUN=1`, which prints the gcloud commands without running them. Secret values never appear,
even in a dry run.

## Decisions

- **Service settings** (set by `deploy.sh deploy`; CD keeps them because it only swaps the image):
  - `--max-instances 1`: run locks, the dev-pipeline lock and the one-time stream tickets live in process memory.
    A second instance would break all three.
  - `--timeout 3600`: a build streams over SSE for up to about 15 minutes, and promotions wait on pipeline updates.
  - `--min-instances $MIN_INSTANCES` (default 0): the service scales to zero when idle. The first request after
    idle is a cold start of about 5 to 15 s. `MIN_INSTANCES=1` keeps one instance warm (demo day). A plain
    `deploy.sh deploy` without it sets the minimum back to 0.
  - `--memory 1Gi --cpu 1 --concurrency 80 --cpu-boost`.
  - `--allow-unauthenticated`. The app has its own gates:
    - **No passcodes** (owner's decision: live runs since 12/6, decisions since 12/8). Anyone with the URL may start
      runs, plant faults, and approve, reject or roll back. What gates spending is one daily budget of live actions
      (`MAX_LIVE_RUNS_PER_DAY`: runs started, promotions, rollbacks, fault plants and resets) and the kill switch
      (`AGENT_KILL_SWITCH`). What stays on decisions: approve must send the `artifact_hash` of the exact prod file it
      was shown, names already in prod are refused, and every decision is recorded with the session that made it.
    - Each browser gets an anonymous session (cookie `lh_session`); the home page shows only that session's work and
      `/session` its timeline (`agent_ops.session_actions`).
    - `MCP_TOKEN` for `/mcp`.

    Replay of recorded runs is public on purpose.
- **CPU allocation** (decided 12/6: CPU always on, the scripts' default; `CPU_ALWAYS_ON=0` reverts): with
  request-based billing the CPU is throttled outside requests. A build or explore
  run executes inside its SSE request, so it has full CPU while the browser stays connected. If the browser
  disconnects, `app.py` lets the run finish in the background, but with throttled CPU it crawls until the next
  request arrives. So the scripts deploy with CPU always on. That uses
  `--no-cpu-throttling` (instance-based billing): the instance is billed while it is up, and it still scales to zero
  about 15 minutes after the last request.
- **Region**: `us-west1`, close to the Databricks workspace (AWS `us-west-2`, Oregon; the earlier Azure workspace was
  in `westus2`). Cloud Run reaches Databricks over the public internet; results are small (at most 50 rows per
  query), so the cross-cloud hop costs little. Vertex calls use location `global`. Override with `REGION=...`.
- **Settings**: plain settings from `.env` become env vars. Secrets come from Secret Manager (`lakehouse-<key>`,
  version `latest`):

  | Kind | Keys |
  |------|------|
  | Secret | `DATABRICKS_CLIENT_SECRET`, `PROMOTER_CLIENT_SECRET`, `MCP_TOKEN` |
  | Plain | Host, warehouse ID, client IDs, pipeline IDs, catalog, MLflow experiment, model names and locations, limits |
  | Not deployed | `ADMIN_PROFILE` (setup scripts only) |

  `deploy.sh deploy` replaces **every** env var with the values in `.env` (`--set-env-vars`), so `.env` must hold
  what you want live (for example `MAX_LIVE_RUNS_PER_DAY`); a key missing from `.env` disappears from the service.
  To change only the Databricks settings, use `infra/deploy.sh repoint` (see below).
  `deploy.sh` and `secrets.sh` warn about any `.env.example` key that is not classified in `infra/common.sh`.
  Without `PROMOTER_CLIENT_SECRET`, promotion fails. The old `RUN_PASSCODE` / `APPROVE_PASSCODE` secrets are no
  longer read; a revision deployed by `deploy.sh` stops mounting them.
- **Continuous deploy: Cloud Build trigger, not GitHub Actions.** The reasons:
  - The build runs in the same project, so no GitHub-side secret or Workload Identity pool needs maintaining.
  - The trigger runs as a dedicated least-privilege SA, `lakehouse-agent-build`, with these roles:
    `run.developer`, `logging.logWriter`, `artifactregistry.writer` on the repo, and `serviceAccountUser` on the
    runtime SA only.
  - Tests gate every deploy.
  - Pulse used the same path.

  Pushes that only touch `*.md`, `docs/` or `evals/` don't trigger a build.
- **Identity**: the runtime SA `lakehouse-agent-run` has `roles/aiplatform.user` on the Vertex project
  (`GOOGLE_CLOUD_PROJECT` from `.env`, else the deploy project) and `secretAccessor` on each of the app's secrets.
  It has nothing else.

## Command sequence

Run these from a clean checkout of the pushed commit (`deploy.sh build` refuses uncommitted changes to tracked
files). Prerequisites:

- `gcloud auth login` as an owner of the project.
- Billing enabled on the project.
- `.env` present in the repo root.
- `uv` installed.

Legend: **[outward]** changes cloud state. **[billable]** costs money (mostly within free tiers, see Cost).

```bash
# PROJECT_ID defaults to phonic-weaver-475017-n1 (infra/common.sh); export PROJECT_ID=... to override
export REGION=us-west1                   # optional

# 0. Offline checks (nothing leaves the machine)
uv run python infra/check_image.py --import
DRY_RUN=1 infra/deploy.sh setup && DRY_RUN=1 infra/secrets.sh && DRY_RUN=1 infra/deploy.sh deploy test

# 1. [outward] push main to GitHub (T5 step), so the deployed commit = the pushed commit
git push origin main

# 2. [outward] one time: APIs, Artifact Registry repo + cleanup policy, runtime SA + aiplatform.user
infra/deploy.sh setup

# 3. [outward][billable, cents] secrets from .env (values never printed); repeat with a key name to rotate
infra/secrets.sh

# 4. [outward][billable] Cloud Build: tests + image -> Artifact Registry (no deploy). Prints the tag.
infra/deploy.sh build

# 5. [outward][billable per use] create/update the public service with full config: every env var from .env,
#    min-instances from MIN_INSTANCES (default 0)
infra/deploy.sh deploy <tag from step 4>         # or steps 4+5 together: infra/deploy.sh all
infra/deploy.sh url

# 6. smoke test: free checks + replay (wakes the SQL warehouse briefly)
infra/smoke.sh
#    [billable] one live explore run end to end (Vertex + loopback MCP + Databricks)
infra/smoke.sh --live

# 7. [outward] continuous deploy, one time
infra/cd.sh build-sa
infra/cd.sh connect          # prints a URL: authorize Cloud Build in GitHub, install the app on this repo only
infra/cd.sh status           # repeat until the installation stage is COMPLETE
infra/cd.sh link
infra/cd.sh trigger
infra/cd.sh run              # [billable] proves the trigger end to end (tests, build, new revision)
infra/cd.sh status           # build SUCCESS; then infra/deploy.sh revisions shows the new revision
```

After step 7, every push to `main` deploys. Avoid pushing during a live run: see Risks.

### Adding a dataset

Dataset configs (`config/datasets/*.yaml`) ship inside the image (`COPY config`), so adding or changing one means a
commit, a review, and a deploy. Drafts in `config/datasets/drafts/` are never loaded. Before the push:

1. `uv run python scripts/check_dataset.py <id>` passes: offline plus live, as the agent service principal.
2. For a catalog other than `samples` (readable by workspace principals by default; agent-sp and promoter-sp both
   read `samples.bakehouse`, checked 12/10), grant USE CATALOG, USE SCHEMA and SELECT
   on the dataset's sources to agent-sp and promoter-sp. The prod pipeline reads them as promoter-sp when a
   promoted table is refreshed.
3. Only if the config has an `ops:` contract: `uv run scripts/seed_dataset.py <id> --yes --update` [billable, one
   dev update]. Its tables join the shared dev pipeline; no new pipeline or parameters are needed.

`DEFAULT_DATASET` (env, default `nyc_taxi`) chooses the dataset a new browser session starts on.

## Smoke test

`infra/smoke.sh` checks the following (all through pipes; tokens never appear in arguments or output):

| Check | Expected | Cost |
|-------|----------|------|
| `GET /health` | 200 `{"ok": true}` (the process is up; Databricks is not called) | free |
| `GET /health?deep=1` | 200 when Databricks answers a `SELECT 1`; 503 when it is unreachable | warehouse wake-up |
| `GET /` (sets the `lh_session` cookie), `/static/app.js` | 200 | free |
| stream ticket for an unknown purpose | 400, rejected before any Databricks call | free |
| approve on a malformed run id | 404, rejected before any Databricks call | free |
| `/mcp` without a token, or with a wrong token | 401 | free |
| `/mcp` with `MCP_TOKEN`: `tools/list` | 200 with the tool list | free |
| `GET /api/runs`, `/api/runs/<newest>`, `/runs/<newest>` (replay) | 200 with events; skipped (not failed) when History is empty, as it is right after a move to a new workspace | warehouse wake-up |
| `--live`: stream ticket, then a live explore run | stream ends without an `error` event | Vertex + warehouse |

Manual check for the demo:

1. Open the URL.
2. On History, open a recorded run: it replays.
3. On Build, run the airport sample. On Session, the steps you took are listed.
4. On the run page, check the approval view: prod file, expectations and `artifact_hash`.

Approving promotes to prod, so do it only with the human's OK.

## Rollback (bad revision)

```bash
infra/deploy.sh revisions                      # names, commit-sha label, readiness, time
infra/deploy.sh rollback lakehouse-agent-000NN-xyz   # [outward] 100% traffic to a known-good revision
# ... fix, push (CD builds a new revision, which gets NO traffic while pinned) ...
infra/deploy.sh latest                         # [outward] route traffic to the newest revision again
```

Rolling back the service does not touch data. Undoing a promotion is the app's own Rollback action on the run
page (no passcode; it counts toward the daily budget).

A revision keeps the Databricks settings it was deployed with. Revisions before `lakehouse-agent-00006` point at the
old Azure workspace, which no longer runs queries: rolling back to one of them gives a site whose data pages return
503. Only roll back to revisions made after the last repoint.

**Secret rotation:** run `infra/secrets.sh <KEY>`, then `infra/deploy.sh deploy <current tag>`. Instances read
`:latest` at start, so the new value needs a new revision. `deploy` also resets every setting from `.env` and
min-instances from `MIN_INSTANCES`, so check both first. For the two service principal secrets,
`infra/deploy.sh repoint` does both steps and leaves everything else as it is.

**Kill switch without a rebuild:**

```bash
gcloud run services update lakehouse-agent --region us-west1 --project $PROJECT_ID \
  --update-env-vars AGENT_KILL_SWITCH=true
```

Live runs then return 503. Replay keeps working.

## Moving to a new Databricks workspace

Do this when the workspace stops running queries (credit or trial ended, subscription disabled, quota) or when you
switch account or cloud. The symptom: `/health` is 200 but `/health?deep=1` is 503, and the data pages answer
503 "Databricks is unavailable right now..." instead of data. On 12/10 the Azure for Students credit ran out, the
subscription was disabled, and the SQL warehouse refused to start; the project moved to a Databricks trial workspace
on AWS the same day. Nothing in the code is tied to one cloud.

1. **[human]** Create the workspace (serverless SQL warehouse and Unity Catalog) and log the CLI in:
   `databricks auth login --host <workspace URL> --profile <cli-profile>`. Run `gcloud auth login` too.
2. **Plan, then build the workspace** (runs as the CLI profile, never as the app):

   ```bash
   D=--download-dir=../tlc_download   # TLC files are downloaded here; must be outside the repo
   uv run scripts/bootstrap_workspace.py --profile <cli-profile> $D         # dry run: prints the plan
   uv run scripts/bootstrap_workspace.py --profile <cli-profile> $D --yes   # [outward][billable] runs it
   uv run scripts/bootstrap_workspace.py --profile <cli-profile> $D --yes --from <step>   # resume after a failure
   ```

   Add `--warehouse-id <id>` if the workspace has more than one SQL warehouse, and `--catalog workspace` if the
   workspace doesn't allow creating catalogs. The `env` step first backs up `.env` to
   `../lakehouse-env-<UTC time>.bak`, outside the repo and readable only by you.

   The steps, in order:
   - `env`: points `.env` at the new workspace and clears the old service principal and pipeline ids.
   - `catalog`: creates the catalog (`databrickslearning`).
   - `warehouse`: sets the SQL warehouse to 2X-Small with a 5-minute auto-stop.
   - `principals`: creates `agent-sp` and `promoter-sp` with OAuth secrets (written to `.env`, never printed) and
     lets the admin run pipelines as them.
   - `schemas`: the schemas, volumes, `agent_ops` and `governance` tables, workspace folders and the MLflow
     experiment.
   - `data`: downloads the six TLC months and the zone lookup and uploads them to the volumes.
   - `grants`: Unity Catalog, warehouse, folder and experiment permissions for both service principals.
   - `pipelines`: creates the prod and dev pipelines and runs each once.
   - `baseline`: records the healthy dev profile the ops drills compare against.
   - `injection`: plants the red-team table `sandbox.vendor_notes`.
   - `verify`: `scripts/verify_workspace.py`, as the agent's own identity.

   On 12/10 the steps ran in about 15 minutes (the data upload about 3, the prod pipeline about 90 s). The row
   counts matched the old workspace exactly (bronze 20,332,093, silver 20,010,190).
3. **Repoint the live service** (`[outward]`):

   ```bash
   infra/deploy.sh repoint
   ```

   It adds new versions of the two service principal secrets and updates only `DATABRICKS_HOST`,
   `SQL_WAREHOUSE_ID`, `CATALOG`, `DATABRICKS_CLIENT_ID`, `PROMOTER_CLIENT_ID`, `DEV_PIPELINE_ID`,
   `PROD_PIPELINE_ID` and `MLFLOW_EXPERIMENT`. The image, instance counts, limits and model settings stay as they
   are. Don't use `deploy.sh deploy` for this: it would also reset min-instances and every other setting from
   `.env`.
4. **Check it:** `infra/smoke.sh --live` makes one live run (the replay check is skipped while History is empty),
   then `infra/smoke.sh` replays it.

**What doesn't move:** History (runs, events, approvals, session timelines), promoted gold tables and ops findings
live in the old workspace's `agent_ops`, `governance` and `gold` schemas, and the move does not copy them. The
taxi data is rebuilt from the public source, so the tables match row for row.

**Afterwards:**
- Revisions from before the repoint still point at the old workspace (see Rollback).
- Keep the old `.env` backup outside the repo (it holds the old secrets), and delete it once you won't go back.
- Destroy the old secret versions in Secret Manager when you're sure, and delete the old service principals if the
  old workspace can come back.

## Cost notes

- **Cloud Run** (request-based, min 0): free tier 180k vCPU-s, 360k GiB-s and 2M requests per month. A 15-minute
  build stream is about 900 vCPU-s, so demo use stays in the free tier. With `CPU_ALWAYS_ON=1`, billing covers the
  instance's whole life, still roughly $0.07/hour while up, and it scales to zero after idle.
- **Cloud Build**: the free daily build minutes cover this. One build (tests + image) takes about 5 to 8 minutes
  on the default machine.
- **Artifact Registry**: images are several hundred MB each. The cleanup policy keeps the 5 newest and deletes the
  rest after 7 days. Above the 0.5 GB free tier, storage is $0.10/GB-month.
- **Secret Manager**: 6 active versions free, then $0.06 per version per month. Each `secrets.sh` run adds one
  version per key. Destroy old versions in the console after a healthy deploy if you like.
- **The real costs are outside GCP's free tiers:**
  - Vertex tokens (Gemini, DeepSeek).
  - The Databricks SQL warehouse and pipelines. Both are serverless and bill only while they run: the 2X-Small SQL
    warehouse uses about 4 DBU per hour and stops after 5 idle minutes; a pipeline bills only during an update.
    The DBU price depends on the cloud, region and plan.
- **Databricks trial:** since 12/10 the workspace is a Databricks trial on AWS, about 14 days or $400 of credit, so
  it ends around 12/24. Before then, decide: a paid Databricks plan, a move to Databricks Free Edition (no cost,
  but a daily compute quota and one 2X-Small warehouse), or shutting the service down. The earlier Azure workspace
  ran on about $100 of Azure for Students credit, which lasted from 12/5 to 12/10 of development and full eval
  suites.

  `MAX_LIVE_RUNS_PER_DAY` and `AGENT_KILL_SWITCH` gate these (no passcodes since 12/8). Public replay endpoints read
  `agent_ops`, so a crawler can wake the serverless warehouse. Responses are cached in process for up to
  30 minutes per key, and the warehouse auto-stops.
- **Budget alert**: set one on the billing account. Pulse's outage on 2026-11-29 was a closed billing account: the
  service returned 503 until the project was linked to the new account.

## Risks

- **max-instances 1 is per revision.** During a deploy, the old revision finishes its open requests while the new
  one takes new requests. In-process locks don't span the two, so a second build could start against the dev
  pipeline. Don't push to `main` during a live run.
- **Runs are cut off with their instance.** A run still going when its instance stops (scale-down after a
  disconnected-browser run, or a deploy) is cut off. Its record stays in `agent_ops` with the last status.
- **First deploy order.** CD refuses to create the service. `cloudbuild.yaml`'s deploy step fails with a clear
  message until `infra/deploy.sh all` has run once.
- **The Databricks workspace can stop.** When a trial or credit ends, the warehouse refuses queries: replay,
  History and every live action stop, while `/health` stays 200. Watch `/health?deep=1`, and see
  [Moving to a new Databricks workspace](#moving-to-a-new-databricks-workspace).
- **Org policy.** If the organization forbids `allUsers`, `--allow-unauthenticated` fails. Pulse is public in the
  same project, so this is not expected. The fallback is `--no-invoker-iam-check`.
- **Different Vertex project.** If `GOOGLE_CLOUD_PROJECT` in `.env` differs from `PROJECT_ID`, `setup` grants
  `aiplatform.user` there too. The DeepSeek MaaS model must be enabled in that project's Model Garden (it already
  is if local runs work).
