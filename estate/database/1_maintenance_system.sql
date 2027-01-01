-- The maintenance system of Nordhavet keeps its stock in a PostgreSQL database.
-- This part of the estate needs a database of yours, so the daily batch leaves
-- it out and no check holds its table. Any PostgreSQL that runs with
-- wal_level = logical will do.
--
-- 1. In PostgreSQL, as its administrator, in a database named maintenance:
--
--      CREATE TABLE stock_moves (
--        move_id     integer PRIMARY KEY,
--        material_no text          NOT NULL,
--        place       text          NOT NULL,
--        quantity    numeric(12,3) NOT NULL,
--        moved_on    date          NOT NULL
--      );
--      INSERT INTO stock_moves VALUES
--        (1, '10-4711', 'Dusavik',   40, '2026-03-02'),
--        (2, '10-4711', 'Nordhavet', -6, '2026-03-04'),
--        (3, '20-0815', 'Dusavik',   12, '2026-03-05');
--
--      CREATE ROLE deltaforge LOGIN REPLICATION PASSWORD '...';
--      GRANT SELECT ON stock_moves TO deltaforge;
--      CREATE PUBLICATION nh_stock_moves FOR TABLE stock_moves;
--      SELECT pg_create_logical_replication_slot('nh_stock_moves', 'pgoutput');
--
-- 2. In DeltaForge, store the password of that login as the credential
--    maintenance_password: in the app, or with CREATE CREDENTIAL in the SQL
--    editor. A password never goes into a file of a repository.
--
-- 3. Write where your database is in the place of localhost, and run this file
--    once. A compute node on another machine does not find your localhost.

CREATE CONNECTION IF NOT EXISTS maintenance_system
  TYPE = postgresql
  OPTIONS (host = 'localhost', database = 'maintenance', username = 'deltaforge')
  CREDENTIAL = maintenance_password;

-- The table the database's own is read through. It holds no rows.
CREATE EXTERNAL TABLE IF NOT EXISTS nordhavet.bronze.stock_moves_source
  CONNECTION maintenance_system TABLE 'public.stock_moves';
