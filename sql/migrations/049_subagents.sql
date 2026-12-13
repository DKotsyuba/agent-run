-- Native subagent tracking and context-window history
-- (docs/subagent-tracking-design.md). Additive: historical executions have no
-- rows and read as "tracking unavailable"; existing messages keep a NULL
-- subagent_id and stay root transcript rows.
CREATE TABLE subagents (
  id TEXT PRIMARY KEY CHECK (id LIKE 'sa-%' AND length(id) BETWEEN 4 AND 64),
  agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
  attempt_id TEXT NOT NULL REFERENCES attempts(id) ON DELETE CASCADE,
  harness TEXT NOT NULL CHECK (harness IN ('codex','claude','opencode')),
  native_ref TEXT NOT NULL CHECK (length(native_ref) BETWEEN 1 AND 128),
  parent_subagent_id TEXT REFERENCES subagents(id) ON DELETE CASCADE,
  depth INTEGER NOT NULL CHECK (depth BETWEEN 1 AND 16),
  kind TEXT NOT NULL CHECK (kind IN ('spawn','review','compact','other')),
  spawn_ref TEXT CHECK (spawn_ref IS NULL OR length(spawn_ref) <= 128),
  label TEXT CHECK (label IS NULL OR length(CAST(label AS BLOB)) <= 128),
  role TEXT CHECK (role IS NULL OR length(CAST(role AS BLOB)) <= 128),
  model TEXT CHECK (model IS NULL OR length(CAST(model AS BLOB)) <= 128),
  effort TEXT CHECK (effort IS NULL OR length(CAST(effort AS BLOB)) <= 32),
  history TEXT NOT NULL DEFAULT 'unknown' CHECK (history IN ('fresh','forked','unknown')),
  fork_turns TEXT CHECK (fork_turns IS NULL OR length(fork_turns) <= 16),
  background INTEGER CHECK (background IN (0,1)),
  task TEXT CHECK (task IS NULL OR length(CAST(task AS BLOB)) <= 65536),
  task_complete INTEGER CHECK (task_complete IN (0,1)),
  status TEXT NOT NULL CHECK (status IN
    ('pending','running','idle','completed','errored','interrupted','shutdown','orphaned','unknown')),
  status_reason TEXT CHECK (status_reason IS NULL OR status_reason IN
    ('root_finished','root_exited','cancelled','supervisor_lost','not_found','closed')),
  terminal INTEGER NOT NULL DEFAULT 0 CHECK (terminal IN (0,1)),
  started_at REAL NOT NULL,
  last_activity_at REAL NOT NULL,
  finished_at REAL,
  active_seconds REAL CHECK (active_seconds IS NULL OR active_seconds >= 0),
  turn_count INTEGER NOT NULL DEFAULT 0 CHECK (turn_count >= 0),
  final_answer TEXT CHECK (final_answer IS NULL OR length(CAST(final_answer AS BLOB)) <= 65536),
  final_answer_complete INTEGER CHECK (final_answer_complete IN (0,1)),
  input_tokens INTEGER,
  output_tokens INTEGER,
  cache_read_tokens INTEGER,
  cache_write_tokens INTEGER,
  reasoning_tokens INTEGER,
  total_tokens INTEGER,
  usage_source TEXT NOT NULL DEFAULT 'none'
    CHECK (usage_source IN ('token_usage_updated','claude_tool_result','none')),
  transcript_complete INTEGER CHECK (transcript_complete IN (0,1)),
  updated_at REAL NOT NULL,
  UNIQUE (attempt_id, native_ref),
  CHECK ((terminal = 1) = (finished_at IS NOT NULL))
);
CREATE INDEX subagents_agent ON subagents(agent_id, started_at);
CREATE INDEX subagents_open ON subagents(attempt_id) WHERE terminal = 0;
-- Foreign-key child lookups when a parent subagent row is deleted.
CREATE INDEX subagents_parent ON subagents(parent_subagent_id);

CREATE TABLE context_samples (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
  attempt_id TEXT NOT NULL REFERENCES attempts(id) ON DELETE CASCADE,
  subagent_id TEXT REFERENCES subagents(id) ON DELETE CASCADE,
  at REAL NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('turn','compaction')),
  used_tokens INTEGER CHECK (used_tokens >= 0),
  window_tokens INTEGER CHECK (window_tokens > 0),
  compact_limit_tokens INTEGER CHECK (compact_limit_tokens > 0),
  pre_compaction_tokens INTEGER CHECK (pre_compaction_tokens >= 0),
  trigger TEXT CHECK (trigger IS NULL OR trigger IN ('auto','manual')),
  source TEXT NOT NULL CHECK (source IN
    ('codex_token_usage','codex_compacted','claude_message_usage','claude_compact_boundary'))
);
CREATE INDEX context_samples_thread ON context_samples(attempt_id, subagent_id, seq);
CREATE INDEX context_samples_agent ON context_samples(agent_id, subagent_id, seq);
CREATE INDEX context_samples_subagent ON context_samples(subagent_id);

-- Closure (D7): when an attempt or its execution ends, every still-open row
-- becomes terminal. A row still pending or running is orphaned with the
-- reason the root stopped; other observed states are kept. Run never infers
-- that an orphaned child completed.
CREATE TRIGGER subagents_close_on_attempt
AFTER UPDATE OF finished_at ON attempts
WHEN NEW.finished_at IS NOT NULL AND OLD.finished_at IS NULL
BEGIN
  UPDATE subagents SET
    status_reason = CASE WHEN status IN ('pending','running') THEN
      CASE WHEN EXISTS (SELECT 1 FROM worker_lifecycle w
                        WHERE w.attempt_id = NEW.id AND w.finish_json IS NOT NULL)
             THEN 'root_finished'
           WHEN EXISTS (SELECT 1 FROM commands c
                        WHERE c.agent_id = NEW.agent_id AND c.kind = 'cancel')
             THEN 'cancelled'
           ELSE 'root_exited' END
      ELSE status_reason END,
    status = CASE WHEN status IN ('pending','running') THEN 'orphaned' ELSE status END,
    terminal = 1,
    finished_at = MAX(NEW.finished_at, started_at),
    updated_at = MAX(NEW.finished_at, started_at)
  WHERE attempt_id = NEW.id AND terminal = 0;
END;

CREATE TRIGGER subagents_close_on_terminal
AFTER UPDATE OF status ON agents
WHEN NEW.status IN ('succeeded','failed','timed_out','cancelled','lost')
BEGIN
  UPDATE subagents SET
    status_reason = CASE WHEN status IN ('pending','running') THEN
      CASE NEW.status WHEN 'lost' THEN 'supervisor_lost'
                      WHEN 'cancelled' THEN 'cancelled'
                      ELSE CASE WHEN EXISTS (SELECT 1 FROM worker_lifecycle w
                                             WHERE w.attempt_id = subagents.attempt_id
                                               AND w.finish_json IS NOT NULL)
                                  THEN 'root_finished' ELSE 'root_exited' END END
      ELSE status_reason END,
    status = CASE WHEN status IN ('pending','running') THEN 'orphaned' ELSE status END,
    terminal = 1,
    finished_at = MAX(COALESCE(NEW.finished_at, last_activity_at), started_at),
    updated_at = MAX(COALESCE(NEW.finished_at, last_activity_at), started_at)
  WHERE agent_id = NEW.id AND terminal = 0;
END;

-- No foreign key: retention deletes messages before subagents.
ALTER TABLE messages ADD COLUMN subagent_id TEXT;
CREATE INDEX messages_subagent ON messages(subagent_id, seq) WHERE subagent_id IS NOT NULL;
