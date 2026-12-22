-- Delegated starts (docs/delegated-start.md): the client's model choice and
-- its latest rating, and the model-fit judgement of a verdict. Additive.
ALTER TABLE agent_verdicts ADD COLUMN model_fit TEXT
  CHECK (model_fit IN ('too_weak','fits','stronger_than_needed'));

-- No foreign key to agents: a choice outlives history retention and is deleted
-- only by its own 90-day expiry.
CREATE TABLE model_choices (
  agent_id TEXT NOT NULL PRIMARY KEY,
  owner_uid INTEGER NOT NULL CHECK (owner_uid BETWEEN 0 AND 4294967295),
  request_id TEXT,
  request_digest TEXT NOT NULL,
  admitted_at REAL NOT NULL,
  profile TEXT NOT NULL,
  task TEXT NOT NULL,
  provider TEXT NOT NULL,
  model TEXT NOT NULL,
  effort TEXT,
  selection_json TEXT NOT NULL,
  verdict TEXT CHECK (verdict IN ('accept','reject')),
  reason TEXT CHECK (reason IN ('wrong_solution','incomplete','missing_access','broke_other','environment','other')),
  model_fit TEXT CHECK (model_fit IN ('too_weak','fits','stronger_than_needed')),
  rated_at REAL
);

CREATE UNIQUE INDEX model_choices_request
  ON model_choices(owner_uid, request_id) WHERE request_id IS NOT NULL;
CREATE INDEX model_choices_page ON model_choices(owner_uid, admitted_at, agent_id);
CREATE INDEX model_choices_expiry ON model_choices(admitted_at);
