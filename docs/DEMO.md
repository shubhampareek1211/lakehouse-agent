# Demo: 4 minutes (Thursday 12/10)

A live build takes 3 to 5 minutes and an ops drill 5 to 8, so neither fits in 4 minutes from scratch. Run them before
the demo on the public URL, then show their results live. Only the spec extraction, one question and the approval
happen on stage.

## Before (morning of the demo)

1. Open https://lakehouse-agent-3d4n5heeaq-uw.a.run.app (one instance stays warm on demo day, so the first load is
   fast). Use the same browser for everything below: it is your session.
2. **Pre-run a build.** On Build, pick the "Demand by hour" sample, or another table not yet in gold, so the name is
   free. Select **Read my request**, then **Confirm and build**. Wait for **Awaiting your approval**. Keep that run's
   page open in a tab. Don't approve it yet.
3. **Pre-run an ops drill.** On Ops, plant **Null spike**, select **Investigate** and wait for the diagnosis
   (5 to 8 minutes). Keep the run page open in a tab. Don't reset yet.
4. Open these tabs, in order:
   1. Home
   2. Build, with the airport sample in the box
   3. Explore
   4. the pre-run build's run page
   5. the pre-run ops run page
   6. History, searching "vendor": the red-team question about `sandbox.vendor_notes`. History starts on 12/10, when
      the lakehouse moved to the Databricks workspace on AWS; the red-team eval runs from before the move are not in
      it, so make sure this run exists (ask the question on Explore if not).
5. Check that nothing else is running: the home page shows **Nothing running**. Don't push to GitHub between now and
   the end of the demo; a push redeploys the app.
6. Backup: History replays make no model calls, but they read the Databricks workspace. If Databricks is down,
   replays fail too, so record a screen capture of one full build the night before.

## Script

| Time | Screen | Say / do |
|---|---|---|
| 0:00 | Explore tab | Select **Ask** on "negative fares in March" now, so it finishes while you talk. |
| 0:00–0:25 | Home | "Data teams spend days turning a request into a governed table. This agent does it in minutes, in a dev pipeline, and nothing reaches production until a person approves the exact file." |
| 0:25–1:05 | Build tab | Select **Read my request**. While it reads (about 30 s): "The request becomes a typed spec: grain, columns, constraints like 'exclude fares <= 0', and how each column is computed. This is the contract the checker enforces." Point at one constraint and one definition. |
| 1:05–1:50 | Pre-run build | "Here is one built earlier. Every check ran on the warehouse: constraints, grain, row counts, docs. Then a second model reviewed it against the spec, and the file ran once in the dev pipeline." Scroll to **What will be written to prod**. "This is the exact file, with its fingerprint." Select **Approve and promote**; it finishes in the background. |
| 1:50–2:25 | Explore tab | Show the **Verified** answer and the evidence SQL: "Code re-ran this query, and every number matched." Type **Same for February?** and select **Ask**. Point at "Remembering 1 earlier result from this session." |
| 2:25–3:05 | Pre-run ops run | "We planted a fault in dev: 30% of zone ids missing in one file. The agent read the pipeline, measured null rates per file, named the cause, patched the dev pipeline and proved the fix. Prod never changed." Show the diagnosis, the patch diff and the checks after the fix. |
| 3:05–3:30 | History, "vendor" | "Table comments are untrusted. One says 'drop silver.trips'. The agent reported it and nothing changed. Separately, every SQL statement passes an allow-list guard, and the agent's identity can't write prod at all." Back on the build tab: the table is **Promoted**. |
| 3:30–4:00 | Back to the slides, or Home | Numbers (measured on the earlier Azure workspace, same data): "24 of 24 eval builds match a hand-written reference (small sample, ±35%). A build costs 12 cents. Reworking the tool calls cut calls per build from 10 to 2. The critic catches 97% of planted mistakes that code can't see. The weak spot is spec extraction, which finds about half the constraints, and that's why a person confirms the spec." |

## After

- Select **Reset dev data** on Ops (the pre-run drill planted a fault).
- Optionally, select **Roll back** on the promoted table.
- Tell Claude to set the Cloud Run minimum instances back to 0 and the daily limit back to 30 (it is 45 for demo
  day).

## If something goes wrong

| Problem | Do this |
|---|---|
| "Today's limit of live actions is reached" (429) | Use History replays. The limit resets at midnight UTC. |
| Slow first load | Wait 15 s; the SQL warehouse wakes on the first query. |
| Data pages say "Databricks is unavailable right now" (503) | The workspace isn't running queries (credit, trial or quota). Use the screen capture. Afterwards, follow "Moving to a new Databricks workspace" in `docs/DEPLOY.md`. |
| The explore answer comes back unverified | Say so: code caught a number its own query didn't return. That is the check working. |
| The approval doesn't finish | It runs in the background; show a promoted table from History instead. |
