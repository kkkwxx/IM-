-- M2.1 消息存储：读扩散时间线模型，每会话一条时间线，消息只存一份。

CREATE TABLE IF NOT EXISTS messages (
  id         BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,  -- 物理主键，仅内部使用
  conv_id    VARCHAR(516) COLLATE utf8mb4_0900_bin NOT NULL, -- 会话ID：单聊或群聊，由协议层编码
  seq        BIGINT        NOT NULL,                      -- 会话内逻辑序号，客户端同步的进度刻度
  msg_id     VARCHAR(16) COLLATE utf8mb4_0900_bin NOT NULL, -- 消息幂等键按原字符精确匹配
  sender     VARCHAR(32)   NOT NULL,
  content    VARCHAR(4096) NOT NULL,
  hop        INT UNSIGNED  NOT NULL DEFAULT 0,
  created_at DATETIME(3)   NOT NULL,                      -- 仅展示用，不参与排序
  UNIQUE KEY uk_conv_seq (conv_id, seq),                  -- 保序：同会话不允许重号
  UNIQUE KEY uk_conv_msg (conv_id, msg_id)                -- 幂等：同 msg_id 重试直接冲突
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Redis 发号后的最终结果。普通消息和废号共享主键，二者只能有一个提交。
CREATE TABLE IF NOT EXISTS message_seq_slots (
  conv_id    VARCHAR(516) COLLATE utf8mb4_0900_bin NOT NULL,
  seq        BIGINT NOT NULL,
  aborted    BOOLEAN NOT NULL,
  settled    BOOLEAN NOT NULL DEFAULT FALSE,
  created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (conv_id, seq),
  KEY idx_unsettled (settled, conv_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS message_sync_watermarks (
  conv_id     VARCHAR(516) COLLATE utf8mb4_0900_bin NOT NULL PRIMARY KEY,
  settled_seq BIGINT NOT NULL DEFAULT 0,
  legacy_seq  BIGINT NOT NULL DEFAULT 0,
  direct_a VARBINARY(128) GENERATED ALWAYS AS (
    CASE SUBSTRING_INDEX(conv_id, ':', 1)
      WHEN 'p' THEN LEFT(CAST(SUBSTRING_INDEX(SUBSTRING_INDEX(conv_id, ':', 2), ':', -1) AS BINARY), 128)
      WHEN 'p2' THEN LEFT(UNHEX(SUBSTRING_INDEX(SUBSTRING_INDEX(conv_id, ':', 2), ':', -1)), 128)
    END) VIRTUAL,
  direct_b VARBINARY(128) GENERATED ALWAYS AS (
    CASE SUBSTRING_INDEX(conv_id, ':', 1)
      WHEN 'p' THEN LEFT(CAST(SUBSTRING_INDEX(conv_id, ':', -1) AS BINARY), 128)
      WHEN 'p2' THEN LEFT(UNHEX(SUBSTRING_INDEX(conv_id, ':', -1)), 128)
    END) VIRTUAL,
  INDEX idx_direct_a (direct_a, conv_id),
  INDEX idx_direct_b (direct_b, conv_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 升级旧库前先停止所有旧版 Logic 实例，确保历史 seq 不再有在途写入。
-- 重复导入时跳过已有序号记录的会话，保留已迁移会话的水位和历史上限。
INSERT INTO message_sync_watermarks (conv_id, settled_seq, legacy_seq)
SELECT m.conv_id COLLATE utf8mb4_0900_bin, MAX(m.seq), MAX(m.seq)
FROM messages m
WHERE NOT EXISTS (SELECT 1 FROM message_seq_slots s WHERE s.conv_id = m.conv_id COLLATE utf8mb4_0900_bin)
GROUP BY m.conv_id COLLATE utf8mb4_0900_bin
ON DUPLICATE KEY UPDATE settled_seq = message_sync_watermarks.settled_seq;

-- M2.4 鉴权
CREATE TABLE IF NOT EXISTS users (
  id            BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  username      VARCHAR(32)  NOT NULL,
  password_hash CHAR(60)     NOT NULL,                     -- bcrypt，自带盐
  created_at    DATETIME(3)  NOT NULL,
  UNIQUE KEY uk_username (username)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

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

-- refresh token 只存 SHA-256 哈希：库泄露也拿不到可用 token；可吊销是它相对 JWT 的核心价值
CREATE TABLE IF NOT EXISTS refresh_tokens (
  id         BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  uid        VARCHAR(32)  NOT NULL,
  token_hash CHAR(64)     NOT NULL,
  expires_at DATETIME(3)  NOT NULL,
  created_at DATETIME(3)  NOT NULL,
  UNIQUE KEY uk_token_hash (token_hash),
  KEY idx_uid (uid)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- M4 群聊（groups 是 MySQL 8.0 保留字，表名需反引号）
CREATE TABLE IF NOT EXISTS `groups` (
  id           CHAR(16)    NOT NULL PRIMARY KEY,
  name         VARCHAR(64) NOT NULL,
  owner_uid    VARCHAR(32) NOT NULL,
  status       TINYINT     NOT NULL DEFAULT 0,
  created_at   DATETIME(3) NOT NULL,
  updated_at   DATETIME(3) NOT NULL,
  dissolved_at DATETIME(3) NULL,
  KEY idx_owner_uid (owner_uid)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS group_members (
  group_id  CHAR(16)    NOT NULL,
  uid       VARCHAR(32) NOT NULL,
  joined_at DATETIME(3) NOT NULL,
  PRIMARY KEY (group_id, uid),
  KEY idx_uid_group (uid, group_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS inbox_settings (
  uid VARBINARY(128) NOT NULL,
  conv_id VARCHAR(516) COLLATE utf8mb4_0900_bin NOT NULL,
  read_seq BIGINT NOT NULL DEFAULT 0,
  pinned BOOLEAN NOT NULL DEFAULT FALSE,
  muted BOOLEAN NOT NULL DEFAULT FALSE,
  PRIMARY KEY (uid, conv_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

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
