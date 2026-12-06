ALTER TABLE runs ALTER COLUMN attempt SET DEFAULT 1;
UPDATE runs SET attempt = attempt + 1 WHERE status = 'pending';
