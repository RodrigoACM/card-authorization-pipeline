-- Deployment history of each environment.
-- deploy.py (run by the deploy workflow on the self-hosted runner) writes one
-- row per deployment: the commit, the one it replaced, the migrations it
-- applied, the database backup taken before them, and the outcome. The
-- control panel reads it to show which version runs where.

CREATE TABLE IF NOT EXISTS audit.deployments (
    deployment_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    environment text NOT NULL CHECK (environment IN ('dev', 'prod')),
    commit_sha text NOT NULL CHECK (commit_sha ~ '^[0-9a-f]{40}$'),
    previous_sha text CHECK (previous_sha IS NULL OR previous_sha ~ '^[0-9a-f]{40}$'),
    branch text NOT NULL,
    status text NOT NULL CHECK (status IN ('succeeded', 'failed')),
    migrations_applied text[] NOT NULL DEFAULT '{}',
    backup_file text,
    workflow_run_url text,
    message text,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz
);

CREATE INDEX IF NOT EXISTS deployments_environment_recorded_at
    ON audit.deployments (environment, recorded_at DESC);

COMMENT ON TABLE audit.deployments IS
    'One row per deployment of the pipeline to this environment, written by deploy.py.';
