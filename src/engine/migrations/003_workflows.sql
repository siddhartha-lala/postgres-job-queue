CREATE TABLE workflows (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    scope text NOT NULL,
    key text NOT NULL,
    fingerprint text NOT NULL,
    specification text NOT NULL,
    replay_of_workflow_id uuid REFERENCES workflows ON DELETE RESTRICT,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (scope,key)
);
CREATE INDEX workflow_successors ON workflows(replay_of_workflow_id);
ALTER TABLE jobs
    ADD COLUMN workflow_id uuid REFERENCES workflows ON DELETE RESTRICT,
    ADD COLUMN node_name text,
    ADD UNIQUE(workflow_id,node_name),
    ADD UNIQUE(workflow_id,id),
    ADD CHECK ((workflow_id IS NULL) = (node_name IS NULL)),
    ADD CHECK (workflow_id IS NULL OR replay_of_job_id IS NULL);
CREATE TABLE job_dependencies (
    workflow_id uuid NOT NULL,
    child uuid NOT NULL,
    parent uuid NOT NULL,
    PRIMARY KEY(child,parent),
    FOREIGN KEY(workflow_id,child) REFERENCES jobs(workflow_id,id),
    FOREIGN KEY(workflow_id,parent) REFERENCES jobs(workflow_id,id),
    CHECK (parent<>child)
);
CREATE INDEX children_by_parent ON job_dependencies(parent);
