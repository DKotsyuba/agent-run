-- Task records v1 (docs/task-records.md): resume reasons, replacements,
-- orchestrator verdicts, one exported record per terminal execution, and the
-- model-response reference of transcript rows. Additive: historical rows keep
-- NULL (unknown) values and their turn metrics stay unmeasured.
ALTER TABLE agents ADD COLUMN resume_reason TEXT CHECK (resume_reason IN ('rework','follow_up','next_step'));
ALTER TABLE agents ADD COLUMN replaces_agent_id TEXT;
ALTER TABLE agents ADD COLUMN rate_reminded_at REAL;
ALTER TABLE agents ADD COLUMN turn_ref_journal INTEGER CHECK (turn_ref_journal IN (0,1));
ALTER TABLE messages ADD COLUMN turn_ref TEXT;
-- Claude subagent rows name the parent tool call; task metrics exclude them.
ALTER TABLE messages ADD COLUMN parent_tool_ref TEXT;

CREATE UNIQUE INDEX agents_replaces_agent_id_unique
  ON agents(replaces_agent_id) WHERE replaces_agent_id IS NOT NULL;

CREATE TABLE agent_verdicts (
  execution_id TEXT NOT NULL PRIMARY KEY REFERENCES agents(id) ON DELETE CASCADE,
  verdict TEXT NOT NULL CHECK (verdict IN ('accept','reject')),
  reason TEXT CHECK (reason IN ('wrong_solution','incomplete','missing_access','broke_other','environment','other')),
  note TEXT CHECK (note IS NULL OR length(note) <= 200),
  at REAL NOT NULL
);

CREATE TABLE task_records (
  execution_id TEXT NOT NULL PRIMARY KEY REFERENCES agents(id) ON DELETE CASCADE,
  agent_id TEXT NOT NULL,
  sequence INTEGER NOT NULL CHECK (sequence >= 1),
  revision INTEGER NOT NULL CHECK (revision >= 1),
  record_json TEXT NOT NULL,
  exported_revision INTEGER NOT NULL DEFAULT 0 CHECK (exported_revision >= 0 AND exported_revision <= revision),
  export_error TEXT,
  export_error_producer TEXT,
  updated_at REAL NOT NULL
);

CREATE INDEX task_records_pending
  ON task_records(updated_at, execution_id) WHERE exported_revision < revision;

-- Executions whose record must be (re)projected. Each later fact bumps the
-- generation so a projection read before it never clears the newer request.
-- Triggers insert with NOT EXISTS, never OR IGNORE: an outer statement's
-- conflict policy (an upsert, OR REPLACE) would override a trigger's.
CREATE TABLE task_record_queue (
  execution_id TEXT NOT NULL PRIMARY KEY REFERENCES agents(id) ON DELETE CASCADE,
  generation INTEGER NOT NULL DEFAULT 0 CHECK (generation >= 0)
);

CREATE TRIGGER task_record_queue_terminal
AFTER UPDATE OF status, started_at, finished_at, failure_kind ON agents
WHEN NEW.status IN ('succeeded','failed','timed_out','cancelled','lost')
BEGIN
  UPDATE task_record_queue SET generation=generation+1 WHERE execution_id=NEW.id;
  INSERT INTO task_record_queue(execution_id,generation) SELECT NEW.id,1
    WHERE NOT EXISTS (SELECT 1 FROM task_record_queue WHERE execution_id=NEW.id);
END;

CREATE TRIGGER task_record_queue_lineage
AFTER INSERT ON agents
WHEN NEW.parent_agent_id IS NOT NULL OR NEW.replaces_agent_id IS NOT NULL
BEGIN
  UPDATE task_record_queue SET generation=generation+1 WHERE execution_id=NEW.parent_agent_id
    OR (NEW.replaces_agent_id IS NOT NULL AND execution_id IN
      (SELECT id FROM agents WHERE id<>NEW.id AND COALESCE(NULLIF(root_agent_id,''),id)=NEW.replaces_agent_id));
  INSERT INTO task_record_queue(execution_id,generation)
    SELECT a.id,1 FROM agents a
    WHERE (a.id=NEW.parent_agent_id
        OR (NEW.replaces_agent_id IS NOT NULL AND a.id<>NEW.id
            AND COALESCE(NULLIF(a.root_agent_id,''),a.id)=NEW.replaces_agent_id))
      AND NOT EXISTS (SELECT 1 FROM task_record_queue q WHERE q.execution_id=a.id);
END;

CREATE TRIGGER task_record_queue_verdict_insert
AFTER INSERT ON agent_verdicts
BEGIN
  UPDATE task_record_queue SET generation=generation+1 WHERE execution_id=NEW.execution_id;
  INSERT INTO task_record_queue(execution_id,generation) SELECT NEW.execution_id,1
    WHERE NOT EXISTS (SELECT 1 FROM task_record_queue WHERE execution_id=NEW.execution_id);
END;

CREATE TRIGGER task_record_queue_verdict_update
AFTER UPDATE ON agent_verdicts
BEGIN
  UPDATE task_record_queue SET generation=generation+1 WHERE execution_id=NEW.execution_id;
  INSERT INTO task_record_queue(execution_id,generation) SELECT NEW.execution_id,1
    WHERE NOT EXISTS (SELECT 1 FROM task_record_queue WHERE execution_id=NEW.execution_id);
END;

CREATE TRIGGER task_record_queue_usage
AFTER INSERT ON run_stats
WHEN EXISTS (SELECT 1 FROM agents WHERE id=NEW.agent_id
  AND status IN ('succeeded','failed','timed_out','cancelled','lost'))
BEGIN
  UPDATE task_record_queue SET generation=generation+1 WHERE execution_id=NEW.agent_id;
  INSERT INTO task_record_queue(execution_id,generation) SELECT NEW.agent_id,1
    WHERE NOT EXISTS (SELECT 1 FROM task_record_queue WHERE execution_id=NEW.agent_id);
END;

CREATE TRIGGER task_record_queue_finish
AFTER UPDATE OF finish_json, idle_seconds ON worker_lifecycle
WHEN EXISTS (SELECT 1 FROM attempts t JOIN agents a ON a.id=t.agent_id WHERE t.id=NEW.attempt_id
  AND a.status IN ('succeeded','failed','timed_out','cancelled','lost'))
BEGIN
  UPDATE task_record_queue SET generation=generation+1
    WHERE execution_id=(SELECT agent_id FROM attempts WHERE id=NEW.attempt_id);
  INSERT INTO task_record_queue(execution_id,generation)
    SELECT t.agent_id,1 FROM attempts t WHERE t.id=NEW.attempt_id
      AND NOT EXISTS (SELECT 1 FROM task_record_queue q WHERE q.execution_id=t.agent_id);
END;
