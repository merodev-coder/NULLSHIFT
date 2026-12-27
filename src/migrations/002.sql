BEGIN;
ALTER TABLE api_keys
 ADD COLUMN IF NOT EXISTS label text DEFAULT 'legacy',
 ADD COLUMN IF NOT EXISTS description text DEFAULT '',
 ADD COLUMN IF NOT EXISTS scopes text[] NOT NULL DEFAULT ARRAY['admin'],
 ADD COLUMN IF NOT EXISTS allowed text[],
 ADD COLUMN IF NOT EXISTS expires timestamptz,
 ADD COLUMN IF NOT EXISTS revoked timestamptz,
 ADD COLUMN IF NOT EXISTS last_used timestamptz;
ALTER TABLE api_keys ALTER COLUMN scopes SET DEFAULT ARRAY[]::text[];
CREATE TABLE IF NOT EXISTS key_audit(digest text, action text, at timestamptz DEFAULT now());
CREATE OR REPLACE FUNCTION audit_key() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
INSERT INTO key_audit(digest,action) VALUES(NEW.digest, TG_OP);
RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS key_changes ON api_keys;
CREATE TRIGGER key_changes AFTER INSERT OR UPDATE OF revoked ON api_keys FOR EACH ROW EXECUTE FUNCTION audit_key();
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS archived timestamptz, ADD COLUMN IF NOT EXISTS trimmed boolean DEFAULT false;
CREATE INDEX IF NOT EXISTS archive_age ON jobs(archived) WHERE archived IS NOT NULL AND NOT trimmed;
CREATE TABLE IF NOT EXISTS projection_repairs(stream_id text PRIMARY KEY, replacement jsonb NOT NULL, at timestamptz DEFAULT now());
COMMIT;
