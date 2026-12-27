BEGIN;
CREATE TABLE IF NOT EXISTS api_keys(digest text PRIMARY KEY, created_at timestamptz DEFAULT now());
CREATE TABLE IF NOT EXISTS queues(name text PRIMARY KEY, config jsonb NOT NULL DEFAULT '{}');
INSERT INTO queues(name) VALUES ('default') ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS jobs(id uuid PRIMARY KEY, queue text REFERENCES queues(name), snapshot jsonb NOT NULL, version bigint NOT NULL);
CREATE TABLE IF NOT EXISTS history(job_id uuid REFERENCES jobs(id),version bigint,event jsonb NOT NULL, PRIMARY KEY(job_id,version));
CREATE INDEX IF NOT EXISTS jobs_queue ON jobs(queue);
COMMIT;
