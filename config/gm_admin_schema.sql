-- gm_admin 独占库 gm_admin 的建表 DDL（与 Java 侧 gm-schema.sql 及 GmInstallation v5 索引对齐，
-- 兼容 ops/schemamigrate.py 静态校验与 MySQL/TiDB 幂等建表）。

CREATE TABLE IF NOT EXISTS `gm_command` (
    `id` VARCHAR(20) NOT NULL,
    `command_type` VARCHAR(16) NOT NULL DEFAULT 'MAIL',
    `operator_name` VARBINARY(512) NOT NULL,
    `approver_name` VARBINARY(512),
    `approved_ms` BIGINT,
    `client_request_id` VARBINARY(128) NOT NULL,
    `player_id` VARCHAR(20) NOT NULL,
    `reason` TEXT NOT NULL,
    `input_json` LONGTEXT NOT NULL,
    `request_json` LONGTEXT NOT NULL,
    `result_json` LONGTEXT,
    `status` VARCHAR(16) NOT NULL,
    `attempt` BIGINT NOT NULL DEFAULT 0,
    `created_ms` BIGINT NOT NULL,
    `updated_ms` BIGINT NOT NULL,
    PRIMARY KEY (`id`),
    UNIQUE KEY `uq_gm_command_request` (`operator_name`, `client_request_id`),
    KEY `idx_gm_command_type_created` (`command_type`, `created_ms`, `id`),
    KEY `idx_gm_command_type_player_created` (`command_type`, `player_id`, `created_ms`, `id`),
    KEY `idx_gm_command_type_status_created` (`command_type`, `status`, `created_ms`, `id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='gm_command';

-- 一次企业登录从发起授权到带着授权码回来之间的中间态：换码时取出即删，五分钟没回来的在下次发起时清掉。
CREATE TABLE IF NOT EXISTS `gm_oidc_attempt` (
    `state` VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    `nonce` VARCHAR(64) NOT NULL,
    `code_verifier` VARCHAR(64) NOT NULL,
    `created_ms` BIGINT NOT NULL,
    PRIMARY KEY (`state`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='gm_oidc_attempt';

-- 后台会话：只存令牌摘要，角色在每次登录时整体替换，到期不续。
CREATE TABLE IF NOT EXISTS `gm_session` (
    `token_sha256` BINARY(32) NOT NULL,
    `operator_name` VARBINARY(64) NOT NULL,
    `roles` VARCHAR(255) NOT NULL,
    `expires_ms` BIGINT NOT NULL,
    PRIMARY KEY (`token_sha256`),
    KEY `idx_gm_session_operator` (`operator_name`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='gm_session';

CREATE TABLE IF NOT EXISTS `gm_command_audit` (
    `id` BIGINT AUTO_INCREMENT NOT NULL,
    `command_id` VARCHAR(20) NOT NULL,
    `operator_name` VARBINARY(512) NOT NULL,
    `event` VARCHAR(16) NOT NULL,
    `attempt` BIGINT NOT NULL,
    `result_json` LONGTEXT,
    `created_ms` BIGINT NOT NULL,
    PRIMARY KEY (`id`),
    KEY `idx_gm_command_audit_command` (`command_id`, `id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='gm_command_audit';
