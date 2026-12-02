-- Upgrade an existing database after applying schema.sql and stopping the older Logic writers.
ALTER TABLE messages
  MODIFY conv_id VARCHAR(516) COLLATE utf8mb4_0900_bin NOT NULL,
  MODIFY msg_id VARCHAR(16) COLLATE utf8mb4_0900_bin NOT NULL;

-- Historical messages predate persisted hop counts. They retain the protocol default.
SET @hop_ddl = IF(EXISTS (SELECT 1 FROM information_schema.COLUMNS
  WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'messages' AND COLUMN_NAME = 'hop'),
  'SELECT 1', 'ALTER TABLE messages ADD COLUMN hop INT UNSIGNED NOT NULL DEFAULT 0');
PREPARE upgrade_hop FROM @hop_ddl;
EXECUTE upgrade_hop;
DEALLOCATE PREPARE upgrade_hop;
ALTER TABLE message_seq_slots MODIFY conv_id VARCHAR(516) COLLATE utf8mb4_0900_bin NOT NULL;
ALTER TABLE message_sync_watermarks MODIFY conv_id VARCHAR(516) COLLATE utf8mb4_0900_bin NOT NULL;

INSERT INTO message_sync_watermarks (conv_id, settled_seq, legacy_seq)
SELECT m.conv_id, MAX(m.seq), MAX(m.seq)
FROM messages m
WHERE NOT EXISTS (SELECT 1 FROM message_seq_slots s WHERE s.conv_id = m.conv_id)
GROUP BY m.conv_id
ON DUPLICATE KEY UPDATE settled_seq = message_sync_watermarks.settled_seq;
