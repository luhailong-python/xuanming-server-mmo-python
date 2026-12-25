-- match 与 team 独占库 mmorpg_match 的建表 DDL
-- 与 Go 侧 proto/team/team_authority.proto、proto/match/match_authority.proto 及 shared/rolefence/rolefence.go 对齐；
-- TiDB 扩展注释在标准 MySQL 下视作普通注释，每条语句幂等可执行。

CREATE TABLE IF NOT EXISTS `team_authority` (
  `team_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `version` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `payload` MEDIUMBLOB COMMENT 'pb:3',
  `state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `idle_expires_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  PRIMARY KEY (`team_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_team_authority_0` (`state`,`idle_expires_ms`,`team_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='team_authority' /*T! PARTITION BY HASH(`team_id`) PARTITIONS 64 */;

CREATE TABLE IF NOT EXISTS `team_membership` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `team_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `epoch` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  PRIMARY KEY (`player_id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='team_membership';

CREATE TABLE IF NOT EXISTS `team_invite_index` (
  `invitee_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `team_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `expires_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  PRIMARY KEY (`invitee_id`,`team_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_team_invite_index_0` (`invitee_id`,`expires_ms`,`team_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='team_invite_index';

CREATE TABLE IF NOT EXISTS `team_application_index` (
  `applicant_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `team_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `expires_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  PRIMARY KEY (`applicant_id`,`team_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_team_application_index_0` (`applicant_id`,`expires_ms`,`team_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='team_application_index';

CREATE TABLE IF NOT EXISTS `team_action_receipt` (
  `actor_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `request_high` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `request_low` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `method` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `payload` MEDIUMBLOB COMMENT 'pb:5',
  `owner_account` VARCHAR(191) NOT NULL DEFAULT '' COMMENT 'pb:6',
  `owner_revision` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `result` MEDIUMBLOB COMMENT 'pb:8',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  PRIMARY KEY (`actor_id`,`request_high`,`request_low`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_team_action_receipt_0` (`created_ms`,`actor_id`,`request_high`,`request_low`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='team_action_receipt' /*T! PARTITION BY HASH(`actor_id`) PARTITIONS 64 */;

CREATE TABLE IF NOT EXISTS `team_launch` (
  `actor_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `request_high` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `request_low` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `team_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `team_version` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `lock_token` VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'pb:6',
  `config_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `target_size` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `member_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `enqueued_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `not_before_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `payload` MEDIUMBLOB COMMENT 'pb:14',
  `owner_account` VARCHAR(191) NOT NULL DEFAULT '' COMMENT 'pb:15',
  `owner_revision` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:16',
  `mode` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:17',
  `pool_region` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:18',
  PRIMARY KEY (`actor_id`,`request_high`,`request_low`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_team_launch_0` (`state`,`enqueued_ms`,`actor_id`,`request_high`,`request_low`),
  INDEX `idx_team_launch_1` (`team_id`,`state`,`enqueued_ms`,`actor_id`,`request_high`,`request_low`),
  INDEX `idx_team_launch_2` (`state`,`mode`,`config_id`,`target_size`,`enqueued_ms`,`actor_id`,`request_high`,`request_low`),
  INDEX `idx_team_launch_3` (`state`,`mode`,`config_id`,`target_size`,`pool_region`,`enqueued_ms`,`actor_id`,`request_high`,`request_low`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='team_launch' /*T! PARTITION BY HASH(`actor_id`) PARTITIONS 64 */;

CREATE TABLE IF NOT EXISTS `team_launch_role` (
  `actor_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `request_high` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `request_low` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  PRIMARY KEY (`actor_id`,`request_high`,`request_low`,`player_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_team_launch_role_0` (`player_id`,`state`,`actor_id`,`request_high`,`request_low`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='team_launch_role';

CREATE TABLE IF NOT EXISTS `match_network_profile` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `payload` MEDIUMBLOB COMMENT 'pb:2',
  `expires_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  PRIMARY KEY (`player_id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_network_profile';

CREATE TABLE IF NOT EXISTS `match_authority_ticket` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `ticket` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:2',
  `request_id` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:3',
  `mode` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `config_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `team_size` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `enqueued_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `not_before_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `zone_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `rating_centi` bigint NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `formation_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `team_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `network_profile` MEDIUMBLOB COMMENT 'pb:14',
  `expires_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:15',
  `selected_region` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:16',
  `owner_account` VARCHAR(191) NOT NULL DEFAULT '' COMMENT 'pb:18',
  `owner_revision` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:19',
  `pool_region` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:20',
  `ranked_context` MEDIUMBLOB COMMENT 'pb:21',
  PRIMARY KEY (`player_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_authority_ticket_0` (`state`,`mode`,`config_id`,`team_size`,`team_id`,`enqueued_ms`,`player_id`),
  INDEX `idx_match_authority_ticket_1` (`state`,`enqueued_ms`,`player_id`),
  INDEX `idx_match_authority_ticket_2` (`state`,`mode`,`config_id`,`team_size`,`team_id`,`pool_region`,`enqueued_ms`,`player_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_authority_ticket' /*T! PARTITION BY HASH(`player_id`) PARTITIONS 64 */;

CREATE TABLE IF NOT EXISTS `match_join_intent` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `request_high` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `request_low` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `request_id` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:2',
  `ticket_record` MEDIUMBLOB COMMENT 'pb:3',
  `cancelled` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `owner_account` VARCHAR(191) NOT NULL DEFAULT '' COMMENT 'pb:7',
  `owner_revision` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `spectator_exit` MEDIUMBLOB COMMENT 'pb:9',
  `exit_prepared` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `request_payload` MEDIUMBLOB COMMENT 'pb:11',
  `state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  PRIMARY KEY (`player_id`,`request_high`,`request_low`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_join_intent_0` (`state`,`player_id`,`request_high`,`request_low`),
  INDEX `idx_match_join_intent_1` (`created_ms`,`player_id`,`request_high`,`request_low`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_join_intent' /*T! PARTITION BY HASH(`player_id`) PARTITIONS 64 */;

CREATE TABLE IF NOT EXISTS `match_direct_intent` (
  `kind` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `owner_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `request_high` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `request_low` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `payload` MEDIUMBLOB COMMENT 'pb:5',
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `cancelled` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `owner_account` VARCHAR(191) NOT NULL DEFAULT '' COMMENT 'pb:8',
  `owner_revision` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `spectator_exits` MEDIUMBLOB COMMENT 'pb:10',
  `exit_prepared` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `start_original` MEDIUMBLOB COMMENT 'pb:12',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  PRIMARY KEY (`kind`,`owner_id`,`request_high`,`request_low`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_direct_intent_0` (`exit_prepared`,`cancelled`,`battle_id`,`kind`,`owner_id`,`request_high`,`request_low`),
  INDEX `idx_match_direct_intent_1` (`kind`,`created_ms`,`owner_id`,`request_high`,`request_low`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_direct_intent' /*T! PARTITION BY HASH(`owner_id`) PARTITIONS 64 */;

CREATE TABLE IF NOT EXISTS `match_role_occupancy` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `owner_kind` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `owner_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `account` VARCHAR(191) NOT NULL DEFAULT '' COMMENT 'pb:4',
  `owner_revision` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `expires_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  PRIMARY KEY (`player_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_role_occupancy_0` (`owner_kind`,`owner_id`,`player_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_role_occupancy';

CREATE TABLE IF NOT EXISTS `match_challenge_invitation` (
  `challenge_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `challenger_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `target_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `config_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `challenger_account` VARCHAR(191) NOT NULL DEFAULT '' COMMENT 'pb:5',
  `challenger_revision` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `target_account` VARCHAR(191) NOT NULL DEFAULT '' COMMENT 'pb:7',
  `target_revision` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `expires_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `custom_rules_payload` MEDIUMBLOB COMMENT 'pb:13',
  PRIMARY KEY (`challenge_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_challenge_invitation_0` (`target_player_id`,`state`,`expires_ms`,`challenge_id`),
  INDEX `idx_match_challenge_invitation_1` (`challenger_player_id`,`state`,`expires_ms`,`challenge_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_challenge_invitation';

CREATE TABLE IF NOT EXISTS `match_formation` (
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `operation_id` VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'pb:2',
  `state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `physical_region` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `target_node_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `target_instance_id` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:6',
  `target_endpoint` VARCHAR(255) NOT NULL DEFAULT '' COMMENT 'pb:7',
  `mode` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `config_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `members` MEDIUMBLOB COMMENT 'pb:10',
  `create_request` MEDIUMBLOB COMMENT 'pb:11',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `deadline_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `retry_at_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `activity_context` MEDIUMBLOB COMMENT 'pb:15',
  `requeue_on_failure` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:16',
  `prepared` MEDIUMBLOB COMMENT 'pb:17',
  `outcome_protocol_version` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:18',
  `preflight_supported_version` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:19',
  `preflight_instance_id` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:20',
  `adopted_outcome_protocol_version` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:21',
  `adopted_outcome_observed` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:22',
  `release_track` VARCHAR(32) NOT NULL DEFAULT '' COMMENT 'pb:23',
  `ranked_context` MEDIUMBLOB COMMENT 'pb:24',
  `ranked_season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:25',
  `tournament_context` MEDIUMBLOB COMMENT 'pb:26',
  `custom_duel_rules` MEDIUMBLOB COMMENT 'pb:27',
  `is_wuxing_tower` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:28',
  `jianghu_duel_context` MEDIUMBLOB COMMENT 'pb:29',
  `trial_vow_mask` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:30',
  `tactical_puzzle_context` MEDIUMBLOB COMMENT 'pb:31',
  PRIMARY KEY (`battle_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_formation_0` (`state`,`retry_at_ms`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_formation' /*T! PARTITION BY HASH(`battle_id`) PARTITIONS 64 */;

CREATE TABLE IF NOT EXISTS `match_battle_completion` (
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `raw_payload` MEDIUMBLOB COMMENT 'pb:2',
  `payload_digest` VARBINARY(64) NOT NULL DEFAULT '' COMMENT 'pb:3',
  `format_version` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `archived_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `source_topic` VARCHAR(191) NOT NULL DEFAULT '' COMMENT 'pb:6',
  `source_partition` int NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `source_offset` bigint NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `decision` int NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `source_kind` int NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `placement_operation_id` VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'pb:11',
  `target_instance_id` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:12',
  `outcome_protocol_version` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `result_published` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `next_retry_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:15',
  PRIMARY KEY (`battle_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_battle_completion_0` (`decision`,`result_published`,`next_retry_ms`,`battle_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_battle_completion' /*T! PARTITION BY HASH(`battle_id`) PARTITIONS 64 */;

CREATE TABLE IF NOT EXISTS `match_battle_settlement_source` (
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `settlement_proto` MEDIUMBLOB COMMENT 'pb:3',
  `payload_digest` VARBINARY(64) NOT NULL DEFAULT '' COMMENT 'pb:4',
  `archived_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `owner_account` VARCHAR(191) NOT NULL DEFAULT '' COMMENT 'pb:6',
  `owner_revision` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `issued_at_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `inbox_seq` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `inbox_state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `dispatch_state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `next_retry_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  PRIMARY KEY (`battle_id`,`player_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_battle_settlement_source_0` (`dispatch_state`,`inbox_state`,`next_retry_ms`,`battle_id`,`player_id`),
  INDEX `idx_match_battle_settlement_source_1` (`player_id`,`dispatch_state`,`battle_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_battle_settlement_source' /*T! PARTITION BY HASH(`player_id`) PARTITIONS 64 */;

CREATE TABLE IF NOT EXISTS `match_spectator` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `operation_id` VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'pb:2',
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `target_endpoint` VARCHAR(255) NOT NULL DEFAULT '' COMMENT 'pb:4',
  `target_instance_id` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:5',
  `state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `request_payload` MEDIUMBLOB COMMENT 'pb:7',
  `owner_account` VARCHAR(191) NOT NULL DEFAULT '' COMMENT 'pb:8',
  `owner_revision` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `add_request` MEDIUMBLOB COMMENT 'pb:10',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `request_high` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `request_low` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  PRIMARY KEY (`player_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_spectator_0` (`updated_ms`,`player_id`),
  INDEX `idx_match_spectator_1` (`state`,`player_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_spectator';

CREATE TABLE IF NOT EXISTS `match_spectator_intent` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `request_high` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `request_low` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `original` MEDIUMBLOB COMMENT 'pb:4',
  `request_payload` MEDIUMBLOB COMMENT 'pb:5',
  `owner_account` VARCHAR(191) NOT NULL DEFAULT '' COMMENT 'pb:6',
  `owner_revision` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `close_tip` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `delivery` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  PRIMARY KEY (`player_id`,`request_high`,`request_low`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_spectator_intent_0` (`state`,`created_ms`,`player_id`,`request_high`,`request_low`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_spectator_intent';

CREATE TABLE IF NOT EXISTS `match_spectator_head` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `operation_id` VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'pb:2',
  PRIMARY KEY (`player_id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_spectator_head';

CREATE TABLE IF NOT EXISTS `match_global_policy` (
  `policy_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `contract_digest` VARBINARY(32) NOT NULL DEFAULT '' COMMENT 'pb:2',
  PRIMARY KEY (`policy_id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_global_policy';

CREATE TABLE IF NOT EXISTS `match_battle_report` (
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `match_mode` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `battle_config_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `envelope` MEDIUMBLOB COMMENT 'pb:5',
  `envelope_digest` VARBINARY(64) NOT NULL DEFAULT '' COMMENT 'pb:6',
  `ref_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  PRIMARY KEY (`battle_id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_battle_report';

CREATE TABLE IF NOT EXISTS `match_player_battle_report` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `summary` MEDIUMBLOB COMMENT 'pb:4',
  PRIMARY KEY (`player_id`,`created_ms`,`battle_id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_player_battle_report';

CREATE TABLE IF NOT EXISTS `match_manual_resolution` (
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `action` int NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `formation_class` int NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `failed_check` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:4',
  `operator_name` VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'pb:5',
  `reason` VARCHAR(191) NOT NULL DEFAULT '' COMMENT 'pb:6',
  `resolved_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `formation_digest_before` VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'pb:8',
  `formation_before` MEDIUMBLOB COMMENT 'pb:9',
  `tickets_before` MEDIUMBLOB COMMENT 'pb:10',
  `effective_deadline_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `replica_instance` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:12',
  `approval_id` VARCHAR(32) NOT NULL DEFAULT '' COMMENT 'pb:13',
  `approver` VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'pb:14',
  PRIMARY KEY (`battle_id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_manual_resolution';

-- ---- 战斗剧本表（proto/match/match_authority.proto）----

CREATE TABLE IF NOT EXISTS `match_battle_script` (
  `script_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `owner_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `revision` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `content` MEDIUMBLOB COMMENT 'pb:4',
  `review_state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `approved_revision` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `approved_content` MEDIUMBLOB COMMENT 'pb:7',
  `reject_reason` VARCHAR(191) NOT NULL DEFAULT '' COMMENT 'pb:8',
  `submitted_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `reviewed_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  PRIMARY KEY (`script_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_battle_script_0` (`owner_player_id`,`script_id`),
  INDEX `idx_match_battle_script_1` (`review_state`,`submitted_ms`,`script_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_battle_script';

CREATE TABLE IF NOT EXISTS `match_battle_script_review` (
  `script_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `revision` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `owner_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `approved` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `reviewer` VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'pb:5',
  `reason` VARCHAR(191) NOT NULL DEFAULT '' COMMENT 'pb:6',
  `reviewed_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `content` MEDIUMBLOB COMMENT 'pb:8',
  PRIMARY KEY (`script_id`,`revision`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_battle_script_review_0` (`reviewed_ms`,`script_id`,`revision`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_battle_script_review';

CREATE TABLE IF NOT EXISTS `match_battle_script_loadout` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `match_mode` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `battle_config_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `origin` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `official_script_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `player_script_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  PRIMARY KEY (`player_id`,`match_mode`,`battle_config_id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_battle_script_loadout';

-- ---- Elo 评分与投榜发件箱表（proto/match/match_authority.proto）----

CREATE TABLE IF NOT EXISTS `match_rating` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `mode` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `rating_centi` bigint NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `games` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `score_changed_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  PRIMARY KEY (`player_id`,`mode`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_rating';

CREATE TABLE IF NOT EXISTS `match_rating_applied` (
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `payload_digest` VARBINARY(64) NOT NULL DEFAULT '' COMMENT 'pb:2',
  `applied_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  PRIMARY KEY (`battle_id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_rating_applied';

CREATE TABLE IF NOT EXISTS `match_rank_source` (
  `source_epoch` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `mode` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `shard` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `produced_cursor` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `committed_cursor` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `board_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `stopped` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:5',
  PRIMARY KEY (`source_epoch`,`mode`,`shard`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_rank_source';

CREATE TABLE IF NOT EXISTS `match_rank_outbox` (
  `source_epoch` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `mode` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `shard` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `source_cursor` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `request_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `entries` MEDIUMBLOB COMMENT 'pb:4',
  PRIMARY KEY (`source_epoch`,`mode`,`shard`,`source_cursor`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_rank_outbox';

CREATE TABLE IF NOT EXISTS `match_rank_removal` (
  `mode` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  PRIMARY KEY (`mode`,`player_id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_rank_removal';

-- ---- 论剑排位首发 V1 权威表（proto/match/match_authority.proto）----

CREATE TABLE IF NOT EXISTS `match_ranked_season` (
  `season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `season_key` VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'pb:2',
  `rank_generation` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `source_epoch` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `rule_version` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `rollover_stage` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `start_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `end_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `rank_board_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `expected_rank_cursor` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `champion_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `champion_name` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:14',
  `champion_rating_centi` bigint NOT NULL DEFAULT 0 COMMENT 'pb:15',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:16',
  `rollover_cursor_high` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:17',
  `rollover_cursor_low` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:18',
  `ranked_player_count` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:19',
  PRIMARY KEY (`season_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_ranked_season_0` (`state`,`season_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_ranked_season';

CREATE TABLE IF NOT EXISTS `match_ranked_unsettled` (
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `featured_builds` MEDIUMBLOB COMMENT 'pb:3',
  PRIMARY KEY (`battle_id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_ranked_unsettled';

CREATE TABLE IF NOT EXISTS `match_ranked_admission_gate` (
  `stripe_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `closed_season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  PRIMARY KEY (`stripe_id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_ranked_admission_gate';

CREATE TABLE IF NOT EXISTS `match_ranked_player_prefs` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `character_preset_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `pet_preset_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `rule_version` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `cosmetic_loadout` MEDIUMBLOB COMMENT 'pb:5',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  PRIMARY KEY (`player_id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_ranked_player_prefs';

CREATE TABLE IF NOT EXISTS `match_ranked_player_season` (
  `season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `qualified` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `qualified_at_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `rating_centi` bigint NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `peak_rating_centi` bigint NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `peak_tier` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `valid_matches` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `wins` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `losses` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `draws` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `milestone_bits` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `honor_bits` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `final_rank` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:15',
  `current_win_streak` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:16',
  `best_win_streak` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:17',
  `rank_achieved_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:18',
  `standing_key` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:19',
  PRIMARY KEY (`season_id`,`player_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_ranked_player_season_0` (`player_id`,`season_id`),
  INDEX `idx_match_ranked_player_season_1` (`season_id`,`standing_key`,`player_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_ranked_player_season';

CREATE TABLE IF NOT EXISTS `match_ranked_reward` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `reward_kind` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `tier_value` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `item_code` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:5',
  `granted_at_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  PRIMARY KEY (`player_id`,`season_id`,`reward_kind`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_ranked_reward';

CREATE TABLE IF NOT EXISTS `match_ranked_battle` (
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `settled_at_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `summary` MEDIUMBLOB COMMENT 'pb:5',
  PRIMARY KEY (`battle_id`,`player_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_ranked_battle_0` (`player_id`,`settled_at_ms`,`battle_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_ranked_battle';

CREATE TABLE IF NOT EXISTS `match_ranked_rivalry` (
  `season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `opponent_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `opponent_name` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:4',
  `wins` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `losses` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `draws` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `last_outcome` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `last_battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `decided_battles` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  PRIMARY KEY (`season_id`,`player_id`,`opponent_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_ranked_rivalry_0` (`season_id`,`player_id`,`decided_battles`,`updated_ms`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_ranked_rivalry';

CREATE TABLE IF NOT EXISTS `match_ranked_featured_build` (
  `season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `build_key` VARCHAR(191) NOT NULL DEFAULT '' COMMENT 'pb:2',
  `season_seal_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `starter_pet_table_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `core_skill_ids` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:5',
  `appearances` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `wins` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `high_tier_wins` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `featured_battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `featured_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `featured_player_name` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:11',
  `featured_rating_centi` bigint NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `featured_team_size` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `featured_total_rounds` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:15',
  `build_key_high` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:16',
  `build_key_low` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:17',
  PRIMARY KEY (`season_id`,`build_key_high`,`build_key_low`) /*T![clustered_index] CLUSTERED */,
  UNIQUE KEY `uk_match_ranked_featured_build` (`season_id`,`build_key`),
  INDEX `idx_match_ranked_featured_build_0` (`season_id`,`high_tier_wins`,`wins`,`featured_rating_centi`),
  INDEX `idx_match_ranked_featured_build_1` (`featured_battle_id`),
  INDEX `idx_match_ranked_featured_build_2` (`featured_player_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_ranked_featured_build';

-- ---- 江湖生死状与恩怨录（proto/match/match_authority.proto）----

CREATE TABLE IF NOT EXISTS `match_jianghu_duel_invitation` (
  `duel_invite_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `writ_tier` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `team_size` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `challenger_captain_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `target_captain_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `challenger_account` VARCHAR(191) NOT NULL DEFAULT '' COMMENT 'pb:7',
  `challenger_revision` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `target_account` VARCHAR(191) NOT NULL DEFAULT '' COMMENT 'pb:9',
  `target_revision` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `zone_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `side_a_guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `side_a_guild_name` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:13',
  `side_b_guild_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `side_b_guild_name` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:15',
  `members_payload` MEDIUMBLOB COMMENT 'pb:16',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:17',
  `expires_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:18',
  `confirm_deadline_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:19',
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:20',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:21',
  PRIMARY KEY (`duel_invite_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_jianghu_duel_invitation_0` (`target_captain_id`,`state`,`expires_ms`,`duel_invite_id`),
  INDEX `idx_match_jianghu_duel_invitation_1` (`challenger_captain_id`,`state`,`expires_ms`,`duel_invite_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_jianghu_duel_invitation';

CREATE TABLE IF NOT EXISTS `match_jianghu_duel_cooldown` (
  `challenger_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `target_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `cooldown_until_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `day_key` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `daily_unmatched_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  PRIMARY KEY (`challenger_player_id`,`target_player_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_jianghu_duel_cooldown_0` (`challenger_player_id`,`day_key`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_jianghu_duel_cooldown';

CREATE TABLE IF NOT EXISTS `match_grudge_relation` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `owner_revision` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `peer_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `peer_name` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:4',
  `wins` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `losses` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `draws` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `win_streak` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `lose_streak` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `last_battle_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `dismissed` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:11',
  PRIMARY KEY (`player_id`,`owner_revision`,`peer_player_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_grudge_relation_0` (`player_id`,`owner_revision`,`last_battle_ms`),
  INDEX `idx_match_grudge_relation_1` (`peer_player_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_grudge_relation';

CREATE TABLE IF NOT EXISTS `match_grudge_log` (
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `owner_revision` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `peer_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `outcome_for_self` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `total_rounds` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `writ_tier` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `team_size` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `finished_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  PRIMARY KEY (`player_id`,`owner_revision`,`peer_player_id`,`battle_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_grudge_log_0` (`player_id`,`owner_revision`,`peer_player_id`,`finished_ms`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_grudge_log';

CREATE TABLE IF NOT EXISTS `match_grudge_applied` (
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `applied_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  PRIMARY KEY (`battle_id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_grudge_applied';

-- ---- 约战帖与残局坊（proto/match/match_authority.proto）----

CREATE TABLE IF NOT EXISTS `match_trial_challenge_card` (
  `card_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `owner_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `journal_entry_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `vow_mask` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `total_rounds` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `expires_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `card_view` MEDIUMBLOB COMMENT 'pb:9',
  PRIMARY KEY (`card_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_trial_challenge_card_0` (`owner_player_id`,`created_ms`,`card_id`),
  INDEX `idx_match_trial_challenge_card_1` (`expires_ms`,`card_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_trial_challenge_card';

CREATE TABLE IF NOT EXISTS `match_tactical_puzzle` (
  `puzzle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `author_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `author_name` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:3',
  `state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `spec_revision` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `title` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:6',
  `hint_text` VARCHAR(512) NOT NULL DEFAULT '' COMMENT 'pb:7',
  `tag_mask` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `spec_payload` MEDIUMBLOB COMMENT 'pb:9',
  `verified_battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `author_best_rounds` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `attempt_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `clear_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `global_best_rounds` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `like_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:15',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:16',
  `published_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:17',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:18',
  PRIMARY KEY (`puzzle_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_tactical_puzzle_0` (`author_player_id`,`updated_ms`,`puzzle_id`),
  INDEX `idx_match_tactical_puzzle_1` (`state`,`like_count`,`clear_count`,`puzzle_id`),
  INDEX `idx_match_tactical_puzzle_2` (`state`,`published_ms`,`puzzle_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_tactical_puzzle';

CREATE TABLE IF NOT EXISTS `match_tactical_puzzle_clear` (
  `puzzle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `attempts` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `cleared` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `best_rounds` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `liked` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `first_cleared_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  PRIMARY KEY (`puzzle_id`,`player_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_tactical_puzzle_clear_0` (`player_id`,`cleared`,`updated_ms`,`puzzle_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_tactical_puzzle_clear';

CREATE TABLE IF NOT EXISTS `match_tournament_season` (
  `season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `season_key` VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'pb:2',
  `rule_version` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `stage` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `registration_start_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `qualifier_start_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `knockout_start_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `settle_start_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `end_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `battle_team_size` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `roster_max_size` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `knockout_team_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `champion_squad_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `champion_squad_name` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:15',
  `champion_member_summary` VARCHAR(255) NOT NULL DEFAULT '' COMMENT 'pb:16',
  `settled_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:17',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:18',
  `champion_members_blob` MEDIUMBLOB COMMENT 'pb:19',
  `champion_emblem_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:21',
  `third_place_squad_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:22',
  `third_place_squad_name` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:23',
  `third_place_emblem_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:24',
  `final_mvp_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:25',
  `final_mvp_player_name` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:26',
  `final_mvp_score` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:27',
  `champion_honor_bits` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:28',
  `knockout_ranked_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:29',
  `settle_step` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:30',
  `settle_cursor_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:31',
  PRIMARY KEY (`season_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_tournament_season_0` (`stage`,`season_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_tournament_season';

CREATE TABLE IF NOT EXISTS `match_tournament_squad` (
  `squad_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `name` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:3',
  `name_norm` VARCHAR(191) NOT NULL DEFAULT '' COMMENT 'pb:4',
  `captain_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `member_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `qualifier_points` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `qualifier_played` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `qualifier_wins` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `qualifier_losses` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `qualifier_draws` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `seed_rank` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `final_rank` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `registered_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:16',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:17',
  `emblem_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:18',
  `honor_bits` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:19',
  `standings_key` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:20',
  PRIMARY KEY (`squad_id`) /*T![clustered_index] CLUSTERED */,
  UNIQUE KEY `uk_match_tournament_squad` (`season_id`,`name_norm`),
  INDEX `idx_match_tournament_squad_0` (`season_id`,`state`,`standings_key`,`squad_id`),
  INDEX `idx_match_tournament_squad_1` (`season_id`,`final_rank`,`squad_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_tournament_squad';

CREATE TABLE IF NOT EXISTS `match_tournament_member` (
  `season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `squad_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `role` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `starter_slot` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `player_name` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:6',
  `zone_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `joined_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `class_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `gender` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `appearance_id` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:11',
  PRIMARY KEY (`season_id`,`player_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_tournament_member_0` (`squad_id`,`player_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_tournament_member';

CREATE TABLE IF NOT EXISTS `match_tournament_invite` (
  `squad_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `invitee_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `inviter_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `expires_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  PRIMARY KEY (`squad_id`,`invitee_player_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_tournament_invite_0` (`invitee_player_id`,`state`,`expires_ms`,`squad_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_tournament_invite';

CREATE TABLE IF NOT EXISTS `match_tournament_match` (
  `match_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `phase` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `round_index` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `slot_index` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `squad_a_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `squad_b_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `lineup_a` MEDIUMBLOB COMMENT 'pb:8',
  `lineup_b` MEDIUMBLOB COMMENT 'pb:9',
  `ready_a` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `ready_b` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:11',
  `state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `winner_squad_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `outcome` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:15',
  `featured_spectate` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:16',
  `scheduled_start_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:17',
  `deadline_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:18',
  `finished_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:19',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:20',
  `best_of` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:21',
  `current_game_index` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:22',
  `wins_a` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:23',
  `wins_b` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:24',
  `current_leyline_element` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:25',
  `leyline_sequence` VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'pb:26',
  `intermission_deadline_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:27',
  `is_third_place` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:28',
  `mvp_player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:29',
  `mvp_player_name` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:30',
  `mvp_squad_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:31',
  `mvp_score` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:32',
  `mvp_damage` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:33',
  `mvp_healing` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:34',
  `mvp_controls` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:35',
  `banned_leyline_a` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:36',
  `banned_leyline_b` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:37',
  PRIMARY KEY (`match_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_tournament_match_0` (`season_id`,`phase`,`round_index`,`slot_index`),
  INDEX `idx_match_tournament_match_1` (`battle_id`),
  INDEX `idx_match_tournament_match_2` (`season_id`,`phase`,`state`,`match_id`),
  INDEX `idx_match_tournament_match_3` (`season_id`,`squad_a_id`,`squad_b_id`),
  INDEX `idx_match_tournament_match_4` (`season_id`,`squad_b_id`,`squad_a_id`),
  INDEX `idx_match_tournament_match_5` (`mvp_player_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_tournament_match';

CREATE TABLE IF NOT EXISTS `match_tournament_match_game` (
  `match_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `game_index` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `phase` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `battle_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `leyline_element` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `winner_squad_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `outcome` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `finished_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  PRIMARY KEY (`match_id`,`game_index`) /*T![clustered_index] CLUSTERED */,
  UNIQUE KEY `uk_match_tournament_match_game` (`battle_id`),
  INDEX `idx_match_tournament_match_game_0` (`season_id`,`battle_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_tournament_match_game';

CREATE TABLE IF NOT EXISTS `match_tournament_cheer` (
  `season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `squad_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `rewarded` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  PRIMARY KEY (`season_id`,`player_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_tournament_cheer_0` (`season_id`,`squad_id`,`player_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_tournament_cheer';

CREATE TABLE IF NOT EXISTS `match_tournament_reward` (
  `season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `tier_kind` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `reward_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `squad_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `final_rank` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `tier_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `gold_amount` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `attachments` MEDIUMBLOB COMMENT 'pb:9',
  `title_code` VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'pb:10',
  `badge_code` VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'pb:11',
  `delivery_state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:12',
  `mail_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:13',
  `claimed_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:14',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:15',
  `mail_title` VARCHAR(255) NOT NULL DEFAULT '' COMMENT 'pb:16',
  `mail_body` VARCHAR(255) NOT NULL DEFAULT '' COMMENT 'pb:17',
  PRIMARY KEY (`season_id`,`player_id`,`tier_kind`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_tournament_reward_0` (`player_id`,`season_id`,`tier_kind`),
  INDEX `idx_match_tournament_reward_1` (`delivery_state`,`updated_ms`,`reward_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_tournament_reward';

CREATE TABLE IF NOT EXISTS `match_tournament_prediction` (
  `season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `match_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `predicted_squad_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `round_index` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `is_third_place` TINYINT(1) NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `player_name` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:7',
  `result_state` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `earned_points` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  `created_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:10',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:11',
  PRIMARY KEY (`season_id`,`player_id`,`match_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_tournament_prediction_0` (`season_id`,`match_id`,`result_state`),
  INDEX `idx_match_tournament_prediction_1` (`season_id`,`result_state`,`player_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_tournament_prediction';

CREATE TABLE IF NOT EXISTS `match_tournament_predictor` (
  `season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `player_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `player_name` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'pb:3',
  `total_predictions` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `hit_count` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `total_points` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  `last_hit_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:7',
  `board_key` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:8',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:9',
  PRIMARY KEY (`season_id`,`player_id`) /*T![clustered_index] CLUSTERED */,
  INDEX `idx_match_tournament_predictor_0` (`season_id`,`board_key`,`player_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_tournament_predictor';

CREATE TABLE IF NOT EXISTS `match_tournament_tally` (
  `season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `tally_kind` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `subject_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  `shard_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:4',
  `tally_count` bigint NOT NULL DEFAULT 0 COMMENT 'pb:5',
  `updated_ms` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'pb:6',
  PRIMARY KEY (`shard_id`,`season_id`,`tally_kind`,`subject_id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_tournament_tally';

CREATE TABLE IF NOT EXISTS `match_tournament_gate` (
  `season_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:1',
  `gate_kind` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:2',
  `stripe_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'pb:3',
  PRIMARY KEY (`stripe_id`,`season_id`,`gate_kind`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='match_tournament_gate';

CREATE TABLE IF NOT EXISTS `role_fence` (
  `player_id` BIGINT UNSIGNED NOT NULL,
  `account` VARBINARY(191) NOT NULL,
  `owner_revision` BIGINT UNSIGNED NOT NULL,
  `freeze_token` BIGINT UNSIGNED NOT NULL,
  `freeze_final` TINYINT(1) NOT NULL,
  `version` BIGINT UNSIGNED NOT NULL,
  `home_zone` INT UNSIGNED NOT NULL,
  `updated_ms` BIGINT UNSIGNED NOT NULL,
  PRIMARY KEY (`player_id`) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
