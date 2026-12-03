CREATE TABLE process_watches (
  id TEXT PRIMARY KEY,
  origin_attempt_id TEXT NOT NULL REFERENCES attempts(id) ON DELETE CASCADE,
  delivery_attempt_id TEXT NOT NULL REFERENCES attempts(id) ON DELETE CASCADE,
  uid INTEGER NOT NULL CHECK (uid >= 0),
  route_digest TEXT NOT NULL,
  pid INTEGER NOT NULL CHECK (pid > 1),
  boot_id TEXT NOT NULL,
  namespace_inode TEXT NOT NULL,
  start_token TEXT NOT NULL,
  started_at_ms INTEGER NOT NULL,
  registered_at REAL NOT NULL,
  next_observation_at REAL NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('live','unavailable','exited','expired')),
  observed_exit_at REAL,
  exit_reason TEXT CHECK (exit_reason IN ('exited','host_reboot')),
  source_ref TEXT,
  marker_digest TEXT,
  marker_state TEXT CHECK (marker_state IN ('seen','unconfirmed')),
  command_id INTEGER UNIQUE REFERENCES commands(id) ON DELETE SET NULL,
  disposition TEXT CHECK (disposition IN ('queued','delivery_unknown','input_started','input_rejected','suppressed')),
  CHECK ((state = 'exited') = (observed_exit_at IS NOT NULL AND exit_reason IS NOT NULL))
);

CREATE UNIQUE INDEX process_watches_live_identity
ON process_watches(boot_id, namespace_inode, pid, start_token)
WHERE state IN ('live','unavailable');

CREATE INDEX process_watches_due
ON process_watches(next_observation_at, id)
WHERE state IN ('live','unavailable');

CREATE INDEX process_watches_delivery ON process_watches(delivery_attempt_id);

CREATE TABLE process_watch_requests (
  attempt_id TEXT NOT NULL REFERENCES attempts(id) ON DELETE CASCADE,
  request_id TEXT NOT NULL,
  request_digest TEXT NOT NULL,
  watch_id TEXT NOT NULL REFERENCES process_watches(id) ON DELETE CASCADE,
  receipt_json TEXT NOT NULL,
  PRIMARY KEY (attempt_id, request_id)
);
