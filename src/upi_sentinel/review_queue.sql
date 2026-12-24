-- The review queue in Lakebase. Safe to run again: it creates what is missing and replaces the rules.
CREATE SCHEMA IF NOT EXISTS review;

CREATE TABLE IF NOT EXISTS review.alerts (
  txn_id text PRIMARY KEY,
  event_ts timestamptz NOT NULL,
  severity text NOT NULL,
  risk_score double precision NOT NULL,
  amount numeric(12, 2) NOT NULL,
  txn_type text,
  txn_status text,
  payer text,               -- Masked, such as ra***@okbank
  payee text,               -- Masked
  payer_customer_id text,
  payee_id text,
  payee_category text,
  city text,
  facts text[] NOT NULL,
  description text NOT NULL,
  description_by text NOT NULL,
  likely_pattern text,
  model_version text,
  content_key bigint NOT NULL,
  published_at timestamptz NOT NULL DEFAULT now(),
  -- Set only by review.decide
  status text NOT NULL DEFAULT 'OPEN'
    CHECK (status IN ('OPEN', 'BLOCKED', 'CLEARED', 'ESCALATED')),
  version integer NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS alerts_queue ON review.alerts (status, risk_score DESC, txn_id);
CREATE INDEX IF NOT EXISTS alerts_payer ON review.alerts (payer_customer_id);

-- Every decision ever made. Nothing is updated or deleted here.
CREATE TABLE IF NOT EXISTS review.decisions (
  decision_id uuid PRIMARY KEY,   -- Made by the browser, so that a repeated request is recognised
  txn_id text NOT NULL REFERENCES review.alerts,
  version integer NOT NULL,       -- 1 for the first decision on an alert, then 2, 3, ...
  decision text NOT NULL CHECK (decision IN ('BLOCK', 'CLEAR', 'ESCALATE')),
  note text NOT NULL DEFAULT '' CHECK (length(note) <= 1000),
  decided_by text NOT NULL CHECK (decided_by <> ''),
  decided_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (txn_id, version)
);

-- The only way to decide. The app may call this, but may not write to the tables itself.
--
-- `expected_version` is the version the analyst was looking at. If someone else decided in the
-- meantime, nothing is stored and the outcome is CONFLICT.
CREATE OR REPLACE FUNCTION review.decide(
  new_id uuid, alert text, expected_version integer, new_decision text, new_note text, analyst text
) RETURNS text
LANGUAGE plpgsql SECURITY DEFINER SET search_path = review, pg_temp AS $$
DECLARE
  current review.alerts;
  earlier review.decisions;
  new_status text := CASE new_decision
    WHEN 'BLOCK' THEN 'BLOCKED' WHEN 'CLEAR' THEN 'CLEARED' WHEN 'ESCALATE' THEN 'ESCALATED' END;
BEGIN
  -- Two decisions on one alert wait for each other here
  SELECT * INTO current FROM review.alerts WHERE txn_id = alert FOR UPDATE;
  IF NOT FOUND THEN
    RETURN 'NOT_FOUND';
  END IF;

  SELECT * INTO earlier FROM review.decisions WHERE decision_id = new_id;
  IF FOUND THEN
    IF (earlier.txn_id, earlier.decision, earlier.decided_by) = (alert, new_decision, analyst) THEN
      RETURN 'STORED';  -- The same request again, for example after a lost answer
    END IF;
    RETURN 'ID_REUSED';
  END IF;

  IF current.version <> expected_version THEN
    RETURN 'CONFLICT';
  ELSIF new_status IS NULL OR new_status = current.status THEN
    RETURN 'NO_CHANGE';
  ELSIF btrim(new_note) = '' AND (new_decision = 'ESCALATE' OR current.status IN ('BLOCKED', 'CLEARED')) THEN
    RETURN 'NOTE_REQUIRED';
  END IF;

  INSERT INTO review.decisions (decision_id, txn_id, version, decision, note, decided_by)
  VALUES (new_id, alert, current.version + 1, new_decision, btrim(new_note), analyst);
  UPDATE review.alerts SET status = new_status, version = current.version + 1 WHERE txn_id = alert;
  RETURN 'STORED';
END $$;

REVOKE ALL ON FUNCTION review.decide FROM PUBLIC;
