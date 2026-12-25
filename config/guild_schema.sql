-- guild 独占库 mmorpg_guild 的建表 DDL（与 Go 侧 proto/guild/guild_db.proto
-- 及 shared/rolefence/rolefence.go 逐字对齐；TiDB 扩展注释在 MySQL 下视作普通注释，每条语句幂等）。

CREATE TABLE IF NOT EXISTS `guild` (
  `guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `name` MEDIUMTEXT COMMENT 'pb:2',
  `leader_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `level` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `announcement` MEDIUMTEXT COMMENT 'pb:5',
  `create_time_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `max_members` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `zone_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `score` bigint NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `funds` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `name_norm` VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL DEFAULT '' COMMENT 'pb:11',
  `score_version` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `renamed_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `emblem_skin_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `unlocked_emblem_bits` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:15',
  PRIMARY KEY (`guild_id`) /*T![clustered_index] CLUSTERED */,
  UNIQUE KEY `uk_guild` (`name_norm`),
  INDEX `idx_guild_0` (`zone_id`),
  INDEX `idx_guild_1` (`leader_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild';

CREATE TABLE IF NOT EXISTS `guild_trial_lobby` (
  `lobby_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `activity_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `initiator_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `view_proto` MEDIUMBLOB COMMENT 'pb:6',
  `original_proto` MEDIUMBLOB COMMENT 'pb:7',
  `consent_proto` MEDIUMBLOB COMMENT 'pb:8',
  `expires_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `launch_deadline_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `due_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `work_shard` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:15',
  PRIMARY KEY (`lobby_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_trial_lobby_0` (`work_shard`,`state`,`due_ms`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_trial_lobby';

CREATE TABLE IF NOT EXISTS `guild_trial_lobby_slot` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `lobby_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `cooldown_until_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  PRIMARY KEY (`player_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_trial_lobby_slot_0` (`lobby_id`,`player_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_trial_lobby_slot';

CREATE TABLE IF NOT EXISTS `guild_trial_launch` (
  `request_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `original_proto` MEDIUMBLOB COMMENT 'pb:4',
  `request_digest` MEDIUMBLOB COMMENT 'pb:5',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `cancel_receipt` MEDIUMBLOB COMMENT 'pb:8',
  `next_check_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `check_attempts` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `realtime_end_tip` MEDIUMBLOB COMMENT 'pb:11',
  `work_shard` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  PRIMARY KEY (`request_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_trial_launch_0` (`battle_id`),
  INDEX `idx_guild_trial_launch_1` (`work_shard`,`state`,`next_check_ms`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_trial_launch';

CREATE TABLE IF NOT EXISTS `guild_trial_launch_role` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `request_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `account` MEDIUMTEXT COMMENT 'pb:3',
  `owner_revision` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  PRIMARY KEY (`player_id`,`request_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_trial_launch_role_0` (`request_id`,`player_id`),
  INDEX `idx_guild_trial_launch_role_1` (`player_id`,`state`,`request_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_trial_launch_role';

CREATE TABLE IF NOT EXISTS `guild_player_state` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  PRIMARY KEY (`player_id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_player_state';

CREATE TABLE IF NOT EXISTS `guild_member` (
  `guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `role` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `join_time_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `last_active_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `contribution_total` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `contribution_balance` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  PRIMARY KEY (`guild_id`,`player_id`) /*T![clustered_index] CLUSTERED */,
  UNIQUE KEY `uk_guild_member` (`player_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_member';

CREATE TABLE IF NOT EXISTS `guild_application` (
  `guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `apply_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `expire_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  PRIMARY KEY (`guild_id`,`player_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_application_0` (`player_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_application';

CREATE TABLE IF NOT EXISTS `guild_player_op_seq` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `stream` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `next_seq` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `epoch` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  PRIMARY KEY (`player_id`,`stream`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_player_op_seq';

CREATE TABLE IF NOT EXISTS `guild_asset_op` (
  `op_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `stream` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `seq` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `kind` int NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `status` int NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `durable` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `attempts` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `next_attempt_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `deadline_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `payload` MEDIUMBLOB COMMENT 'pb:12',
  `ref_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `ref_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `period_key` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:15',
  `contribution_delta` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:16',
  `funds_delta` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:17',
  `reason_tip_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:18',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:19',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:20',
  `lease_until_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:21',
  `lease_token` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:22',
  `tx_type` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:23',
  `last_outcome` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:24',
  `last_reason` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:25',
  `stream_epoch` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:26',
  `resolved_by` MEDIUMTEXT COMMENT 'pb:27',
  `resolve_reason` MEDIUMTEXT COMMENT 'pb:28',
  `last_send_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:29',
  PRIMARY KEY (`op_id`,`player_id`) /*T![clustered_index] CLUSTERED */,
  UNIQUE KEY `uk_guild_asset_op` (`player_id`,`stream`,`stream_epoch`,`seq`),
  INDEX `idx_guild_asset_op_0` (`status`,`next_attempt_ms`,`op_id`,`player_id`),
  INDEX `idx_guild_asset_op_1` (`guild_id`,`op_id`),
  INDEX `idx_guild_asset_op_2` (`player_id`,`stream`,`stream_epoch`,`status`,`seq`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_asset_op' /*T! PARTITION BY HASH(`player_id`) PARTITIONS 64 */;

CREATE TABLE IF NOT EXISTS `guild_daily_counter` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `counter_kind` int NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `ref_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `period_key` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `used_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  PRIMARY KEY (`player_id`,`counter_kind`,`ref_id`,`period_key`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_daily_counter_0` (`period_key`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_daily_counter' /*T! PARTITION BY HASH(`player_id`) PARTITIONS 64 */;

CREATE TABLE IF NOT EXISTS `guild_activity_progress` (
  `guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `activity_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `period_key` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `progress_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `threshold_reached_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `funds_granted` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  PRIMARY KEY (`guild_id`,`activity_id`,`period_key`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_activity_progress';

CREATE TABLE IF NOT EXISTS `guild_trial_battle` (
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `activity_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `period_key` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `guild_period_key` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `initiator_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `state` int NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `settle_result` int NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `rewarded_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `settled_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `launch_request_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `work_shard` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  PRIMARY KEY (`battle_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_trial_battle_0` (`guild_id`,`state`),
  INDEX `idx_guild_trial_battle_1` (`work_shard`,`state`,`created_ms`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_trial_battle';

CREATE TABLE IF NOT EXISTS `guild_trial_reward_owed` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `activity_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `period_key` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `payload` MEDIUMBLOB COMMENT 'pb:6',
  `attempts` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  PRIMARY KEY (`player_id`,`battle_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_trial_reward_owed_0` (`created_ms`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_trial_reward_owed';

CREATE TABLE IF NOT EXISTS `guild_client_request` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `client_request_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `op_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  PRIMARY KEY (`player_id`,`client_request_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_client_request_0` (`created_ms`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_client_request' /*T! PARTITION BY HASH(`player_id`) PARTITIONS 64 */;

CREATE TABLE IF NOT EXISTS `guild_name_hold` (
  `hold_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `name_norm` VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL DEFAULT '' COMMENT 'pb:2',
  `guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `held_until_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  PRIMARY KEY (`hold_id`) /*T![clustered_index] CLUSTERED */,
  UNIQUE KEY `uk_guild_name_hold` (`name_norm`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_name_hold';

CREATE TABLE IF NOT EXISTS `guild_war_leyline` (
  `zone_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `leyline_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `owner_guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `banner_hp` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `shield_until_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `captured_at_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `last_dividend_at_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `last_siege_alert_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  PRIMARY KEY (`zone_id`,`leyline_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_war_leyline_0` (`owner_guild_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_war_leyline';

CREATE TABLE IF NOT EXISTS `guild_war_garrison` (
  `guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `slot_index` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `player_name` MEDIUMTEXT COMMENT 'pb:4',
  `level` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `appearance_id` MEDIUMTEXT COMMENT 'pb:6',
  `pet_name` MEDIUMTEXT COMMENT 'pb:7',
  `pet_table_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `snapshot_payload` MEDIUMBLOB COMMENT 'pb:9',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  PRIMARY KEY (`guild_id`,`slot_index`) /*T![clustered_index] CLUSTERED */,
  UNIQUE KEY `uk_guild_war_garrison` (`player_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_war_garrison';

CREATE TABLE IF NOT EXISTS `guild_war_weekly_progress` (
  `guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `week_key` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `guild_merit` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `dividend_pool_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `mvp1_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `mvp1_merit` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `mvp2_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `mvp2_merit` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `first_win_player1_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `first_win_player2_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `first_win_at_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  PRIMARY KEY (`guild_id`,`week_key`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_war_weekly_progress';

CREATE TABLE IF NOT EXISTS `guild_war_player_state` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `zone_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `peace_mode` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `peace_ready_at_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `open_challenge` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `protect_until_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `streak_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `streak_distinct_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `streak_last_opponent_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `weekly_week_key` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `weekly_merit` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `milestone_claimed_mask` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `dividend_claimed_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `bounty_protect_until_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `last_garrison_refresh_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:15',
  `last_track_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:16',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:17',
  PRIMARY KEY (`player_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_war_player_state_0` (`zone_id`,`open_challenge`,`updated_ms`),
  INDEX `idx_guild_war_player_state_1` (`zone_id`,`streak_count`,`updated_ms`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_war_player_state';

CREATE TABLE IF NOT EXISTS `guild_war_bounty` (
  `bounty_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `zone_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `issuer_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `issuer_guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `target_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `target_guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `tier` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `escrow_silver` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `public_board` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `status` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `escrow_op_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `counter_kills` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `last_counter_attacker_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `hunter_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `created_at_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:15',
  `expires_at_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:16',
  `resolved_at_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:17',
  `escrow_guild_funds` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:18',
  `work_shard` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:19',
  PRIMARY KEY (`bounty_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_war_bounty_0` (`target_player_id`,`status`),
  INDEX `idx_guild_war_bounty_1` (`issuer_guild_id`,`status`),
  INDEX `idx_guild_war_bounty_2` (`zone_id`,`status`,`expires_at_ms`),
  INDEX `idx_guild_war_bounty_3` (`work_shard`,`status`,`expires_at_ms`),
  INDEX `idx_guild_war_bounty_4` (`escrow_op_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_war_bounty';

CREATE TABLE IF NOT EXISTS `guild_war_battle` (
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `zone_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `war_battle_kind` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `leyline_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `bounty_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `attacker_guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `defender_guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `outcome` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `total_rounds` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `banner_hp_before` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `banner_hp_after` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `banner_shielded` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `bounty_outcome_tag` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `jackpot_contribution` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `jackpot_silver` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:15',
  `diminish_percent` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:16',
  `attacker_contribution` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:17',
  `attacker_silver` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:18',
  `attacker_funds` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:19',
  `attacker_merit` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:20',
  `defender_contribution` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:21',
  `defender_silver` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:22',
  `defender_funds` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:23',
  `defender_merit` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:24',
  `summary_payload` MEDIUMBLOB COMMENT 'pb:25',
  `finished_at_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:26',
  `jackpot_merit` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:27',
  `work_shard` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:28',
  PRIMARY KEY (`battle_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_war_battle_0` (`attacker_guild_id`,`finished_at_ms`),
  INDEX `idx_guild_war_battle_1` (`defender_guild_id`,`finished_at_ms`),
  INDEX `idx_guild_war_battle_2` (`attacker_guild_id`,`defender_guild_id`,`finished_at_ms`),
  INDEX `idx_guild_war_battle_3` (`work_shard`,`finished_at_ms`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_war_battle';

CREATE TABLE IF NOT EXISTS `guild_war_rivalry` (
  `guild_id_low` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `guild_id_high` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `week_key` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `clash_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `bounty_marked` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  PRIMARY KEY (`guild_id_low`,`guild_id_high`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_war_rivalry_0` (`guild_id_low`,`week_key`),
  INDEX `idx_guild_war_rivalry_1` (`guild_id_high`,`week_key`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_war_rivalry';

CREATE TABLE IF NOT EXISTS `guild_jianghu_rival_summary` (
  `guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `rival_guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `rival_guild_name` MEDIUMTEXT COMMENT 'pb:3',
  `wins` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `losses` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `draws` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `last_battle_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  PRIMARY KEY (`guild_id`,`rival_guild_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_jianghu_rival_summary_0` (`guild_id`,`last_battle_ms`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_jianghu_rival_summary';

CREATE TABLE IF NOT EXISTS `guild_jianghu_grudge_record` (
  `guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `rival_guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `rival_guild_name` MEDIUMTEXT COMMENT 'pb:4',
  `outcome_for_guild` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `writ_tier` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `team_size` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `total_rounds` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `our_captain_name` MEDIUMTEXT COMMENT 'pb:9',
  `rival_captain_name` MEDIUMTEXT COMMENT 'pb:10',
  `finished_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  PRIMARY KEY (`guild_id`,`battle_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_jianghu_grudge_record_0` (`guild_id`,`finished_ms`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_jianghu_grudge_record';

CREATE TABLE IF NOT EXISTS `guild_war_feud` (
  `feud_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `zone_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `issuer_guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `issuer_guild_name` MEDIUMTEXT COMMENT 'pb:4',
  `target_guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `target_guild_name` MEDIUMTEXT COMMENT 'pb:6',
  `status` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `issuer_wins` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `target_wins` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `issuer_merit` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `target_merit` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `created_at_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `accept_deadline_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `started_at_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `ends_at_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:15',
  `winner_guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:16',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:17',
  PRIMARY KEY (`feud_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_war_feud_0` (`issuer_guild_id`,`status`,`created_at_ms`),
  INDEX `idx_guild_war_feud_1` (`target_guild_id`,`status`,`created_at_ms`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_war_feud';

CREATE TABLE IF NOT EXISTS `guild_jianghu_grudge_applied` (
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `applied_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `work_shard` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  PRIMARY KEY (`battle_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_jianghu_grudge_applied_0` (`work_shard`,`applied_ms`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_jianghu_grudge_applied';

CREATE TABLE IF NOT EXISTS `guild_war_credit_owed` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `op_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `kind` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `tx_type` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `ref_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `period_key` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `payload` MEDIUMBLOB COMMENT 'pb:8',
  `source_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  PRIMARY KEY (`player_id`,`op_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_war_credit_owed_0` (`created_ms`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_war_credit_owed';

CREATE TABLE IF NOT EXISTS `guild_emblem_refund_owed` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `purchase_op_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `emblem_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `payload` MEDIUMBLOB COMMENT 'pb:5',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  PRIMARY KEY (`player_id`,`purchase_op_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_guild_emblem_refund_owed_0` (`created_ms`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='guild_emblem_refund_owed';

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
