-- Claims now increment a run's attempt, so a run waiting to be claimed holds
-- the number of attempts already used.
ALTER TABLE runs ALTER COLUMN attempt SET DEFAULT 0;
UPDATE runs SET attempt = attempt - 1 WHERE status = 'pending';
