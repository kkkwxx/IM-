-- M4.4 联系人关系：每对账号只保留一行，拒绝或移除后保留版本。
CREATE TABLE IF NOT EXISTS user_contacts (
  user_low_id  BIGINT UNSIGNED NOT NULL,
  user_high_id BIGINT UNSIGNED NOT NULL,
  requester_id BIGINT UNSIGNED NOT NULL,
  state ENUM('pending', 'accepted', 'rejected', 'removed') NOT NULL,
  version BIGINT UNSIGNED NOT NULL,
  PRIMARY KEY (user_low_id, user_high_id),
  KEY idx_contact_low_state (user_low_id, state, user_high_id, requester_id),
  KEY idx_contact_high_state (user_high_id, state, user_low_id, requester_id),
  CONSTRAINT fk_contact_low_user FOREIGN KEY (user_low_id) REFERENCES users (id) ON DELETE CASCADE,
  CONSTRAINT fk_contact_high_user FOREIGN KEY (user_high_id) REFERENCES users (id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
