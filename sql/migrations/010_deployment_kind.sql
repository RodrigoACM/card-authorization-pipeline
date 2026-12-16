-- Deployments and rollbacks in the deployment history.
-- deploy.py --rollback (workflow rollback.yml) records kind = 'rollback':
-- the environment went back to an earlier commit of its branch.

ALTER TABLE audit.deployments
    ADD COLUMN IF NOT EXISTS kind text NOT NULL DEFAULT 'deploy'
    CHECK (kind IN ('deploy', 'rollback'));

COMMENT ON COLUMN audit.deployments.kind IS
    'deploy: a merge moved the environment forward; rollback: it went back to an earlier commit by hand.';
