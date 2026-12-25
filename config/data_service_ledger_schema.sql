-- Ledger database of data_service (`<base>_ledger`, never sharded): audit logs, save snapshots and GM recalls.
-- Kept apart from the directory because it is written far more and must not compete for its connections.
-- Applied only by `python -m xuanming schemamigrate --config`; the service just checks it at startup.

-- rollback_database_table.proto: player_snapshot
CREATE TABLE IF NOT EXISTS `player_snapshot` (
  `id` bigint unsigned NOT NULL COMMENT 'pb:1',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `zone_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `snapshot_type` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `created_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `reason` VARCHAR(255) NOT NULL DEFAULT '' COMMENT 'pb:6',
  `operator` VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'pb:7',
  `data` MEDIUMBLOB NOT NULL COMMENT 'pb:8',
  `snapshot_guid` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `source` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `shard` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  PRIMARY KEY (`id`) /*T![clustered_index] CLUSTERED */,
  KEY `idx_player_snapshot_0` (`player_id`, `source`, `created_at`),
  KEY `idx_player_snapshot_1` (`snapshot_guid`),
  KEY `idx_player_snapshot_2` (`zone_id`, `shard`, `created_at`),
  KEY `idx_player_snapshot_3` (`shard`, `created_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='player_snapshot';

-- rollback_database_table.proto: rollback_audit_log
CREATE TABLE IF NOT EXISTS `rollback_audit_log` (
  `id` bigint unsigned NOT NULL COMMENT 'pb:1',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `zone_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `rollback_type` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `snapshot_id_used` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `pre_rollback_snapshot_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `target_time` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `players_affected` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `players_failed` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `reason` TEXT NOT NULL COMMENT 'pb:10',
  `operator` VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'pb:11',
  `created_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `orphans_cleaned` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  PRIMARY KEY (`id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='rollback_audit_log';

-- rollback_database_table.proto: transaction_log
CREATE TABLE IF NOT EXISTS `transaction_log` (
  `tx_id` bigint unsigned NOT NULL COMMENT 'pb:1',
  `timestamp_sec` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `tx_type` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `from_player` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `to_player` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `item_uuid` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `item_config_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `item_quantity` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `currency_type` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `currency_delta` bigint NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `balance_before` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `balance_after` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `correlation_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `extra` MEDIUMTEXT NOT NULL COMMENT 'pb:14',
  `zone_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:15',
  `shard` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:16',
  PRIMARY KEY (`tx_id`) /*T![clustered_index] CLUSTERED */,
  KEY `idx_transaction_log_0` (`from_player`, `timestamp_sec`),
  KEY `idx_transaction_log_1` (`to_player`, `timestamp_sec`),
  KEY `idx_transaction_log_2` (`item_config_id`, `shard`, `timestamp_sec`),
  KEY `idx_transaction_log_3` (`tx_type`, `shard`, `timestamp_sec`),
  KEY `idx_transaction_log_4` (`shard`, `timestamp_sec`),
  KEY `idx_transaction_log_5` (`item_uuid`),
  KEY `idx_transaction_log_6` (`to_player`, `correlation_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='transaction_log';

-- rollback_database_table.proto: gm_recall_batch
CREATE TABLE IF NOT EXISTS `gm_recall_batch` (
  `request_id` bigint unsigned NOT NULL COMMENT 'pb:1',
  `request_digest` VARBINARY(32) NOT NULL COMMENT 'pb:2',
  `plan_digest` VARBINARY(32) NOT NULL COMMENT 'pb:3',
  `recall_kind` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `item_config_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `currency_type` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `time_start` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `time_end` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `operator` VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'pb:9',
  `reason` VARCHAR(255) NOT NULL DEFAULT '' COMMENT 'pb:10',
  `peer_addr` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:11',
  `state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `player_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `op_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `open_ops` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:15',
  `source_rows` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:16',
  `ops_complete` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:17',
  `ops_shortfall` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:18',
  `ops_failed` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:19',
  `amount_requested` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:20',
  `amount_taken` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:21',
  `amount_debt` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:22',
  `amount_shortfall` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:23',
  `cancelled_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:24',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:25',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:26',
  `finished_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:27',
  PRIMARY KEY (`request_id`) /*T![clustered_index] CLUSTERED */,
  KEY `idx_gm_recall_batch_0` (`state`, `created_ms`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='gm_recall_batch';

-- rollback_database_table.proto: gm_recall_op
CREATE TABLE IF NOT EXISTS `gm_recall_op` (
  `op_id` bigint unsigned NOT NULL COMMENT 'pb:1',
  `request_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `stream` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `seq` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `stream_epoch` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `status` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `payload` MEDIUMBLOB NOT NULL COMMENT 'pb:8',
  `tx_type` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `attempts` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `next_attempt_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `lease_until_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `lease_token` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `last_outcome` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `last_reason` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:15',
  `durable` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:16',
  `deadline_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:17',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:18',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:19',
  `last_send_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:20',
  `recall_kind` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:21',
  `currency_type` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:22',
  `item_config_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:23',
  `requested` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:24',
  `taken` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:25',
  `debt` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:26',
  `shortfall` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:27',
  `resolved_by` VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'pb:28',
  `resolve_reason` VARCHAR(255) NOT NULL DEFAULT '' COMMENT 'pb:29',
  PRIMARY KEY (`op_id`) /*T![clustered_index] CLUSTERED */,
  UNIQUE KEY `uk_gm_recall_op` (`player_id`, `stream`, `stream_epoch`, `seq`),
  KEY `idx_gm_recall_op_0` (`status`, `next_attempt_ms`, `op_id`, `player_id`),
  KEY `idx_gm_recall_op_1` (`player_id`, `stream`, `stream_epoch`, `status`, `seq`),
  KEY `idx_gm_recall_op_2` (`player_id`, `status`),
  KEY `idx_gm_recall_op_3` (`request_id`, `op_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='gm_recall_op';

-- rollback_database_table.proto: gm_recall_seq
CREATE TABLE IF NOT EXISTS `gm_recall_seq` (
  `player_id` bigint unsigned NOT NULL COMMENT 'pb:1',
  `stream` int unsigned NOT NULL COMMENT 'pb:2',
  `next_seq` bigint unsigned NOT NULL DEFAULT 1 COMMENT 'pb:3',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `epoch` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  PRIMARY KEY (`player_id`, `stream`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='gm_recall_seq';

-- rollback_database_table.proto: gm_recall_source
CREATE TABLE IF NOT EXISTS `gm_recall_source` (
  `tx_id` bigint unsigned NOT NULL COMMENT 'pb:1',
  `request_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `op_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  PRIMARY KEY (`tx_id`) /*T![clustered_index] CLUSTERED */,
  KEY `idx_gm_recall_source_0` (`request_id`),
  KEY `idx_gm_recall_source_1` (`op_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='gm_recall_source';

-- shared/rolefence: replica of the role fence. Recall dispatch locks it, so a role that is being removed or sold gets no new
-- recall between "are there open recalls?" and the final freeze.
CREATE TABLE IF NOT EXISTS role_fence (
  player_id BIGINT UNSIGNED NOT NULL,
  account VARBINARY(191) NOT NULL,
  owner_revision BIGINT UNSIGNED NOT NULL,
  freeze_token BIGINT UNSIGNED NOT NULL,
  freeze_final TINYINT(1) NOT NULL,
  version BIGINT UNSIGNED NOT NULL,
  home_zone INT UNSIGNED NOT NULL,
  updated_ms BIGINT UNSIGNED NOT NULL,
  PRIMARY KEY(player_id) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB;
