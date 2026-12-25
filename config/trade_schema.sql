-- trade 独占库 mmorpg_trade 的建表 DDL（与 Go 侧 proto/trade/trade_table.proto
-- 及 shared/rolefence/rolefence.go 逐字对齐；TiDB 扩展注释在 MySQL 下视作普通注释，每条语句幂等）。

CREATE TABLE IF NOT EXISTS `trade_listing` (
  `listing_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `seller_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `seller_account` MEDIUMTEXT COMMENT 'pb:3',
  `market_zone` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `seller_zone_at_listing` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `category` int NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `subcategory` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `title` MEDIUMTEXT COMMENT 'pb:8',
  `level` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `price_fen` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `status` int NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `summary` MEDIUMTEXT COMMENT 'pb:12',
  `description` MEDIUMTEXT COMMENT 'pb:13',
  `icon_key` MEDIUMTEXT COMMENT 'pb:14',
  `notice_end_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:15',
  `sale_end_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:16',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:17',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:18',
  `version` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:19',
  PRIMARY KEY (`listing_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_trade_listing_0` (`market_zone`,`status`,`category`,`subcategory`,`price_fen`),
  INDEX `idx_trade_listing_1` (`status`,`category`,`subcategory`,`price_fen`),
  INDEX `idx_trade_listing_2` (`seller_player_id`,`listing_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='trade_listing';

CREATE TABLE IF NOT EXISTS `trade_favorite` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `listing_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  PRIMARY KEY (`player_id`,`listing_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_trade_favorite_0` (`listing_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='trade_favorite';

CREATE TABLE IF NOT EXISTS `trade_player_op_seq` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `stream` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `next_seq` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `epoch` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  PRIMARY KEY (`player_id`,`stream`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='trade_player_op_seq';

CREATE TABLE IF NOT EXISTS `trade_asset_op` (
  `op_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `stream` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `stream_epoch` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `seq` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `kind` int NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `status` int NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `durable` tinyint(1) NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `attempts` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `next_attempt_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `deadline_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `lease_until_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `lease_token` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `tx_type` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `ref_kind` int NOT NULL DEFAULT 0 COMMENT 'pb:15',
  `ref_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:16',
  `payload` MEDIUMBLOB COMMENT 'pb:17',
  `last_outcome` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:18',
  `last_reason` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:19',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:20',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:21',
  `resolved_by` MEDIUMTEXT COMMENT 'pb:22',
  `resolve_reason` MEDIUMTEXT COMMENT 'pb:23',
  `last_send_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:24',
  `escrow_snapshot` MEDIUMBLOB COMMENT 'pb:25',
  `receipt_ack_pending` tinyint(1) NOT NULL DEFAULT 0 COMMENT 'pb:26',
  `business_consumed` tinyint(1) NOT NULL DEFAULT 0 COMMENT 'pb:27',
  PRIMARY KEY (`op_id`,`player_id`) /*T![clustered_index] CLUSTERED */,
  UNIQUE KEY `uk_trade_asset_op` (`player_id`,`stream`,`stream_epoch`,`seq`),
  INDEX `idx_trade_asset_op_0` (`status`,`next_attempt_ms`,`op_id`,`player_id`),
  INDEX `idx_trade_asset_op_1` (`player_id`,`stream`,`stream_epoch`,`status`,`seq`),
  INDEX `idx_trade_asset_op_2` (`ref_kind`,`ref_id`),
  INDEX `idx_trade_asset_op_3` (`receipt_ack_pending`,`op_id`,`player_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='trade_asset_op' /*T! PARTITION BY HASH(`player_id`) PARTITIONS 64 */;

CREATE TABLE IF NOT EXISTS `trade_commerce` (
  `commerce_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `request_key` VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL DEFAULT '' COMMENT 'pb:2',
  `request_digest` MEDIUMBLOB COMMENT 'pb:3',
  `kind` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `status` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `seller_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `buyer_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `market_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `item_config_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `side` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `unit_price` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `quantity` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `filled_quantity` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `currency_type` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `expires_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:15',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:16',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:17',
  `version` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:18',
  `workflow_proto` MEDIUMBLOB COMMENT 'pb:19',
  `parent_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:20',
  `counterparty_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:21',
  `on_book` tinyint(1) NOT NULL DEFAULT 0 COMMENT 'pb:22',
  `work_shard` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:23',
  `fill_settled_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:24',
  `seller_history_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:25',
  `buyer_history_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:26',
  PRIMARY KEY (`commerce_id`) /*T![clustered_index] CLUSTERED */,
  UNIQUE KEY `uk_trade_commerce` (`request_key`),
  INDEX `idx_trade_commerce_0` (`work_shard`,`status`,`updated_ms`),
  INDEX `idx_trade_commerce_1` (`seller_player_id`,`seller_history_ms`,`commerce_id`),
  INDEX `idx_trade_commerce_2` (`buyer_player_id`,`buyer_history_ms`,`commerce_id`),
  INDEX `idx_trade_commerce_3` (`kind`,`market_id`,`item_config_id`,`side`,`status`,`on_book`,`unit_price`,`commerce_id`),
  INDEX `idx_trade_commerce_4` (`kind`,`status`,`commerce_id`),
  INDEX `idx_trade_commerce_5` (`parent_id`,`status`),
  INDEX `idx_trade_commerce_6` (`counterparty_id`,`status`),
  INDEX `idx_trade_commerce_7` (`item_config_id`,`currency_type`,`fill_settled_ms`,`commerce_id`),
  INDEX `idx_trade_commerce_8` (`seller_player_id`,`status`),
  INDEX `idx_trade_commerce_9` (`buyer_player_id`,`status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='trade_commerce';

CREATE TABLE IF NOT EXISTS `trade_commerce_guard` (
  `guard_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  PRIMARY KEY (`guard_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='trade_commerce_guard';

CREATE TABLE IF NOT EXISTS `trade_seller_credit` (
  `seller_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `owner_revision` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `owner_account` MEDIUMTEXT COMMENT 'pb:3',
  `ownership_changed` tinyint(1) NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `ownership_changed_at_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `epoch_started_at_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `completed_orders` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `positive_reviews` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `neutral_reviews` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `negative_reviews` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `violation_count` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `env_credit_cleared` tinyint(1) NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `env_reset_count` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `last_env_changed_at_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `last_ip` MEDIUMTEXT COMMENT 'pb:15',
  `known_devices_json` MEDIUMTEXT COMMENT 'pb:17',
  `credit_score` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:18',
  `star_rating_tenths` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:19',
  `positive_rate_bps` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:20',
  `risk_tier` MEDIUMTEXT COMMENT 'pb:21',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:22',
  `known_networks_json` MEDIUMTEXT COMMENT 'pb:23',
  `cleared_credit_json` MEDIUMTEXT COMMENT 'pb:24',
  PRIMARY KEY (`seller_player_id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='trade_seller_credit';

CREATE TABLE IF NOT EXISTS `trade_seller_review` (
  `order_id` VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL DEFAULT '' COMMENT 'pb:2',
  `seller_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `seller_owner_revision` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `buyer_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `buyer_account` MEDIUMTEXT COMMENT 'pb:6',
  `buyer_ip` MEDIUMTEXT COMMENT 'pb:7',
  `buyer_device_id` MEDIUMTEXT COMMENT 'pb:8',
  `rating` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `counted_for_score` tinyint(1) NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `comment` MEDIUMTEXT COMMENT 'pb:11',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  PRIMARY KEY (`order_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_trade_seller_review_0` (`seller_player_id`,`seller_owner_revision`,`created_ms`),
  INDEX `idx_trade_seller_review_1` (`buyer_player_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='trade_seller_review';

CREATE TABLE IF NOT EXISTS `trade_seller_violation` (
  `seller_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `seller_owner_revision` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `seller_account` MEDIUMTEXT COMMENT 'pb:6',
  `reason` MEDIUMTEXT COMMENT 'pb:7',
  `recorded_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `commerce_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `operator` MEDIUMTEXT COMMENT 'pb:10',
  `approver` MEDIUMTEXT COMMENT 'pb:11',
  `approval_id` MEDIUMTEXT COMMENT 'pb:12',
  `revoked_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `revoke_reason` MEDIUMTEXT COMMENT 'pb:14',
  `revoke_operator` MEDIUMTEXT COMMENT 'pb:15',
  `revoke_approver` MEDIUMTEXT COMMENT 'pb:16',
  `revoke_approval_id` MEDIUMTEXT COMMENT 'pb:17',
  PRIMARY KEY (`commerce_id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='trade_seller_violation';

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
