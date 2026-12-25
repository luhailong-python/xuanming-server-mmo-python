"""跑在内存 sqlite 上的正式 SQL 收件箱，给各服务的用例共用。"""

from sqlite_mysql import SqlitePool

from xuanming.player_inbox import SqlInboxStore


def sqlite_inbox_store(protocol, registry, directory, **options) -> SqlInboxStore:
    return SqlInboxStore(SqlitePool("player_inbox"), protocol, registry, directory, **options)
