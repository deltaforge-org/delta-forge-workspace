-- What comes in:  the partners' folder, nh_partners, as it lies there now
-- What it makes:  the same files under nh_files/landing
--
-- Every other pipeline reads the copy, never the partner's folder. When a
-- partner changes or removes a file, ours is still there to load again from.
--
-- A run takes the files that are new or changed since the last one and opens
-- no other. A file that a partner corrects keeps its name, so the copy takes
-- the place of the earlier one, and the flow that loads it sees that it changed.

PIPELINE collect_deliveries
  DESCRIPTION 'Takes over the files partners and source systems have put out'
  SCHEDULE 'nordhavet_evening', 'permits_arrive'
  BATCH 'nordhavet_daily'
  TAGS 'collect', 'files'
  LIFECYCLE DEVELOPMENT;

FLOW deliveries
  TYPE copy
  SOURCE nh_partners PATH '.'
  INTO nh_files PATH 'landing'
  WITH (
    RECURSIVE          = true,
    PRESERVE_STRUCTURE = true,   -- keep the partners' folders below landing
    OVERWRITE          = true,   -- a corrected file takes the place of the first
    THREADS            = 8
  );
