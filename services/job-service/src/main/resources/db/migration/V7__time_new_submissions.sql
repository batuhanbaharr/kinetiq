ALTER TABLE jobs ADD COLUMN submitted_at timestamptz;
ALTER TABLE jobs ALTER COLUMN submitted_at SET DEFAULT clock_timestamp();
