"""带玩家身份的表都要归类：角色删除、账号注销时是删、去标识还是保留。

规则同 C++ 仓 ``tools/scripts/check_account_deletion_inventory.py``，归类与理由的全文在那边的
``docs/design/account-deletion.md`` §6.2，这里只留一句话。红了怎么办：先决定这张表怎么处理，要删或去标识的把语句
加进那个服务的 ``purge_removed_role``（账号级的加进 ``ACCOUNT_KEYED_TABLES``）并补用例，再把表名写进下面。
「忘了」「量小」不是保留的理由。删没删由各服务的用例证明，这里只管归没归类。
"""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

IDENTITY = re.compile(r"(?:^|_)(?:player\d?_id|(?:actor|leader|captain|author|sender|receiver|owner|applicant|invitee|entity)_id"
                      r"|account|account_id|name|nickname|open_id|ip|device_id)$")

CLASSIFIED = {
    "角色收尾删": """
        account_role_ref player_name player_name_owner account_role_rename account_role_removal player_store player_owner
        friend friend_request friend_block friend_capacity
        guild_member guild_player_state guild_application guild_daily_counter guild_player_op_seq guild_client_request
        guild_war_garrison guild_war_player_state guild_war_credit_owed guild_emblem_refund_owed
        mail_box mail_message mail_state mail_player_op_seq mail_campaign_recipient
        player_inbox_stream player_inbox_gift_refund
        trade_favorite trade_seller_credit
        match_rating match_network_profile match_player_battle_report match_role_occupancy match_spectator
        match_spectator_intent match_spectator_head match_join_intent team_action_receipt match_battle_script
        match_battle_script_loadout match_ranked_player_prefs match_ranked_player_season match_ranked_reward
        match_ranked_battle match_ranked_rivalry match_grudge_relation match_grudge_log match_jianghu_duel_cooldown
        match_trial_challenge_card match_tactical_puzzle match_tactical_puzzle_clear
        match_tournament_cheer match_tournament_prediction match_tournament_predictor match_tournament_reward
        match_tournament_invite match_rank_removal rank_score
    """,
    "账号收尾删，和账号行同一个事务": "account_directory account_role_tradable_quota account_channel_identity",
    "变墓碑：账号置空，行永久留着挡迟到的写": "account_role role_fence rank_removed_entry",
    "去标识：抹掉账号、IP、设备、评语或名字，行留着": """
        player_inbox_item trade_seller_review
        match_tournament_match match_tournament_member match_tournament_season match_ranked_season
        match_ranked_featured_build
    """,
    "保留：只有 player_id，账号行删掉之后还原不出人；各有保留期或是防复活的水位": """
        player_route account_role_admission player_snapshot transaction_log rollback_audit_log player_audit_outbox
        gm_recall_op gm_recall_seq gm_recall_source owner_record owner_transition_log
        guild guild_asset_op guild_war_bounty guild_war_weekly_progress guild_trial_battle guild_trial_lobby
        guild_trial_lobby_slot guild_trial_reward_owed mail_asset_op player_inbox_audit player_inbox_gift_ledger
        trade_asset_op trade_player_op_seq team_membership team_invite_index team_application_index team_launch_role
        match_battle_script_review match_tournament_squad rank_snapshot rank_mail_reward
    """,
    "保留：与别人共有的成交、对局、审计原件，隐私政策写明": """
        account_role_trade account_role_transfer_receipt trade_listing trade_commerce trade_seller_violation
        guild_trial_launch_role guild_jianghu_grudge_record
        match_authority_ticket match_battle_settlement_source match_direct_intent match_challenge_invitation
        match_jianghu_duel_invitation match_manual_resolution team_launch
        gm_command gm_command_audit
    """,
    "保留：法定的订单、支付与商户流水（税务、退款争议）": """
        payment_intent payment_txn commerce_consignment commerce_consignment_order commerce_official_owner
        commerce_seller_guard commerce_seller_income commerce_withdrawal
    """,
    "30 天 TTL：滥用举证": """
        chat_send_authority chat_world_retraction chat_report chat_repeat_event chat_private_daily_target
        chat_platform_recheck chat_platform_recheck_claim chat_platform_recheck_done
    """,
    "保留：不是游戏内注册的账号，走运维工单": "user_accounts sys_user sys_user_oauth",
    "不是玩家信息：帮名、区名、节点名、后台管理员、运维给测试号手填的编号": """
        guild_war_feud guild_jianghu_rival_summary owner_instance_lease zone_config zone_whitelist gm_session
    """,
}

_CREATE = re.compile(r"CREATE TABLE(?: IF NOT EXISTS)? `?([a-z_]\w*)`?\s*\((.*?)(?:ENGINE|;)", re.S)
_COLUMN = re.compile(r'[(,"`\s]([a-z_]\w*)`?\s+(?:BIGINT|INT|VARCHAR|VARBINARY|CHAR|BINARY|TEXT|MEDIUMTEXT)\b', re.I)


def tables_with_identity() -> dict[str, tuple[str, list[str]]]:
    """表名 -> (文件, 像玩家身份的列)。扫 ``config/*.sql`` 与源码里手写的 CREATE TABLE。"""
    found = {}
    for path in (*sorted((ROOT / "config").glob("*.sql")), *sorted((ROOT / "src").rglob("*.py"))):
        text = path.read_text(encoding="utf-8-sig")
        if path.suffix == ".py":
            text = re.sub(r'"\s*\n\s*f?"', "", text)  # 相邻字符串拼成的语句接起来看
        for table, body in _CREATE.findall(text):
            columns = sorted({column for column in _COLUMN.findall(body) if IDENTITY.search(column)})
            if columns:
                found.setdefault(table, (path.relative_to(ROOT).as_posix(), columns))
    return found


def test_every_table_holding_player_identity_is_classified_once():
    names = [name for group in CLASSIFIED.values() for name in group.split()]
    assert len(names) == len(set(names)), "a table is classified twice"
    found = tables_with_identity()
    assert len(found) > 100, "the scan no longer sees the schemas"
    unclassified = {table: where for table, where in found.items() if table not in names}
    assert not unclassified, f"decide what account deletion does with these tables: {unclassified}"


def test_account_keyed_tables_go_with_the_account_row():
    from xuanming.data_service.sql_store import ACCOUNT_KEYED_TABLES

    assert set(ACCOUNT_KEYED_TABLES) == set(CLASSIFIED["账号收尾删，和账号行同一个事务"].split())
    assert ACCOUNT_KEYED_TABLES[-1] == "account_directory"
