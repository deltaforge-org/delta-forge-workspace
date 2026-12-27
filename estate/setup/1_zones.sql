-- The three zones of the estate. Run this file once, on its own, before the
-- others in this folder.
--
-- CHANGE THE FOLDER FIRST: write where you cloned the repository in the place
-- of C:/nordhavet/estate, in both paths.
--
-- On a cloud deployment, put the folders `outbox`, `schemas` and `rules` in a
-- storage account and name its connection instead of a path:
--   CREATE ZONE IF NOT EXISTS nh_partners CONNECTION partner_storage STORAGE_ROOT = 'outbox';

-- The partners' side: what they and the source systems put out. DeltaForge
-- only reads here. With a real partner this is their bucket or container.
CREATE ZONE IF NOT EXISTS nh_partners
  STORAGE_ROOT = 'C:/nordhavet/estate/outbox'
  COMMENT 'Files as partners and source systems deliver them';

-- Our own files: what was taken over (landing), what goes out (sent), and the
-- schemas and rules the flows read files by.
CREATE ZONE IF NOT EXISTS nh_files
  STORAGE_ROOT = 'C:/nordhavet/estate'
  COMMENT 'Files Nordhavet keeps: taken over, and sent out';

-- The tables. Without a path, the zone gets a folder of its own under the
-- storage DeltaForge is set up with.
CREATE ZONE IF NOT EXISTS nordhavet
  COMMENT 'The tables of Nordhavet Energy';
