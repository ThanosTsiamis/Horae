-- Upgrade path for databases created before the stable fire id was introduced.
-- Harmless on a fresh V1 database because the column already exists there.
ALTER TABLE horae_schedule ADD COLUMN IF NOT EXISTS fire_id VARCHAR(36);
