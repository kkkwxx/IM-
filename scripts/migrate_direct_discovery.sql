-- Run after migrate_conversation_ids.sql. Existing watermark rows are indexed during ALTER.
SET @discovery_ddl = IF(
  EXISTS (SELECT 1 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'message_sync_watermarks' AND COLUMN_NAME = 'direct_a'),
  'SELECT 1',
  'ALTER TABLE message_sync_watermarks ADD COLUMN direct_a VARBINARY(128) GENERATED ALWAYS AS (
    CASE SUBSTRING_INDEX(conv_id, '':'', 1)
      WHEN ''p'' THEN LEFT(CAST(SUBSTRING_INDEX(SUBSTRING_INDEX(conv_id, '':'', 2), '':'', -1) AS BINARY), 128)
      WHEN ''p2'' THEN LEFT(UNHEX(SUBSTRING_INDEX(SUBSTRING_INDEX(conv_id, '':'', 2), '':'', -1)), 128)
    END) VIRTUAL,
ADD COLUMN direct_b VARBINARY(128) GENERATED ALWAYS AS (
    CASE SUBSTRING_INDEX(conv_id, '':'', 1)
      WHEN ''p'' THEN LEFT(CAST(SUBSTRING_INDEX(conv_id, '':'', -1) AS BINARY), 128)
      WHEN ''p2'' THEN LEFT(UNHEX(SUBSTRING_INDEX(conv_id, '':'', -1)), 128)
    END) VIRTUAL,
ADD INDEX idx_direct_a (direct_a, conv_id),
ADD INDEX idx_direct_b (direct_b, conv_id)'
);
PREPARE discovery_upgrade FROM @discovery_ddl;
EXECUTE discovery_upgrade;
DEALLOCATE PREPARE discovery_upgrade;
