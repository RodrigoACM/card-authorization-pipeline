# Releases and rollback

## Releases

Every successful production deployment (the merge of a promotion pull request into `main`) becomes a GitHub release with a semantic version, with the pull requests merged since the previous release as notes. The tag is the latest `vX.Y.Z` plus one patch; label the promotion pull request `release:minor` or `release:major` to bump that part instead. The build-up counts as 0.x: one minor per roadmap stage, one patch per fix promoted within it, from `v0.1.0` (the batch contract) to `v0.11.1`. Those tags point at the old promotion merges and are created once by **Actions → Tag history** from [`.github/release-history.tsv`](../.github/release-history.tsv). `v1.0.0` marks production readiness: with no semantic tag in place yet, the next production release takes it; otherwise label that promotion `release:major`. The earlier `prod-YYYY.MM.DD-<run>` releases stay as they are and can still be rolled back to. The `release` job of `deploy.yml` creates it on a GitHub-hosted machine, so the write token never reaches the self-hosted runner. Development is not tagged: every merge into `develop` is its own version, listed in the control panel's **Deployments** card (`audit.deployments`).

## Rolling back

**Actions → Rollback → Run workflow**, choose the environment and give a release tag (or a commit of the branch). `rollback.yml` runs on the self-hosted runner, in the same concurrency group as the deployments, and calls `deploy.py --rollback`:

1. The commit must be an earlier one of the environment's branch, already in its clone.
2. **Migrations only go forward.** If the database has a migration that the commit does not have, the rollback is refused before anything is paused. Undo a schema change with a new migration in a pull request, or, in an emergency, restore the `pg_dump` taken before it (`~/backups/card-authorization-pipeline/`, production only) by hand.
3. Otherwise the same steps as a deployment: pause the DAG, reset the clone to the commit, reinstall what changed, rebuild dbt and the extract when `dbt/` changed, restart, check health and DAG imports, unpause.
4. The history records it with `kind = 'rollback'` (migration 010).

A rollback is a stopgap. The branch on GitHub still has the bad commit, so the next merge deploys forward from the rolled-back commit, with whatever it contains: fix forward, or revert the bad pull request, before the next merge.

Data is not rolled back. Batches published while the bad version ran stay published; [reprocess](production.md#reprocessing-days) the affected days after the rollback if they need it.
