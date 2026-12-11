-- M4.4 资料独立于账号，旧账号首次编辑时才创建资料行。
CREATE TABLE IF NOT EXISTS user_profiles (
  user_id    BIGINT UNSIGNED NOT NULL PRIMARY KEY,
  nickname   VARCHAR(32) NOT NULL DEFAULT '',
  avatar_key CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NULL,
  avatar_png MEDIUMBLOB NULL,
  UNIQUE KEY uk_profile_avatar (avatar_key),
  KEY idx_profile_nickname (nickname),
  CONSTRAINT fk_profile_user FOREIGN KEY (user_id) REFERENCES users (id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
