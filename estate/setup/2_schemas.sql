-- The schemas of the zone nordhavet. Run it after 1_zones.sql.

CREATE SCHEMA IF NOT EXISTS nordhavet.bronze COMMENT 'As delivered: typed, nothing left out or worked out';
CREATE SCHEMA IF NOT EXISTS nordhavet.silver COMMENT 'One row per thing, kept up to date';
CREATE SCHEMA IF NOT EXISTS nordhavet.gold   COMMENT 'What reports and people read: facts, dimensions, results';
CREATE SCHEMA IF NOT EXISTS nordhavet.keys   COMMENT 'The number each business key has been given';
CREATE SCHEMA IF NOT EXISTS nordhavet.qc     COMMENT 'What the quality rules found in each file';
CREATE SCHEMA IF NOT EXISTS nordhavet.expected COMMENT 'What the tables must hold, worked out without DeltaForge';
