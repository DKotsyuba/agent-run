-- Accept native OpenCode root samples while retaining existing sample IDs and order.
ALTER TABLE context_samples RENAME TO context_samples_v49;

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
    ('codex_token_usage','codex_compacted','claude_message_usage','claude_compact_boundary','opencode_message_usage'))
);

INSERT INTO context_samples (
  seq, agent_id, attempt_id, subagent_id, at, kind, used_tokens, window_tokens,
  compact_limit_tokens, pre_compaction_tokens, trigger, source
)
SELECT seq, agent_id, attempt_id, subagent_id, at, kind, used_tokens, window_tokens,
       compact_limit_tokens, pre_compaction_tokens, trigger, source
FROM context_samples_v49;

-- Preserve the high-water mark even if retention removed the newest samples.
UPDATE sqlite_sequence SET seq = MAX(seq, COALESCE(
  (SELECT seq FROM sqlite_sequence WHERE name = 'context_samples_v49'), 0
)) WHERE name = 'context_samples';
INSERT INTO sqlite_sequence (name, seq)
SELECT 'context_samples', seq FROM sqlite_sequence
WHERE name = 'context_samples_v49'
  AND NOT EXISTS (SELECT 1 FROM sqlite_sequence WHERE name = 'context_samples');

DROP TABLE context_samples_v49;
CREATE INDEX context_samples_thread ON context_samples(attempt_id, subagent_id, seq);
CREATE INDEX context_samples_agent ON context_samples(agent_id, subagent_id, seq);
CREATE INDEX context_samples_subagent ON context_samples(subagent_id);
