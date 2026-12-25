"""资产指令的待办对账：真 SQL 跑在 sqlite 上，表结构取自 config/mail_schema.sql。"""

import asyncio
import time

import pytest
from sqlite_mysql import SqlitePool

from xuanming import metrics
from xuanming.asset_metrics import AssetOpMetrics, pending_class
from xuanming.asset_redelivery import ABANDON_AFTER_MS

NOT_HERE, UNKNOWN, RETRY = 4, 0, 3


@pytest.mark.parametrize("row, expected", (
    ((900, 1, UNKNOWN, 0), "alert"),
    ((900, 0, UNKNOWN, 0), "online_retry"),  # 还没投过，谈不上答了 UNKNOWN
    ((100, 1, UNKNOWN, 0), "alert"),  # 要人看的优先于挂得久
    ((100, 9, RETRY, 0), "abandon_candidate"),
    ((900, 9, NOT_HERE, 0), "offline"),
    ((900, 9, NOT_HERE, 27006), "online_retry"),  # 场景自己答的「不在这」
))
def test_pending_class(row, expected):
    assert pending_class(*row, abandon_before_ms=500) == expected


def test_pending_rows_are_aged_and_counted_by_the_replica_that_owns_shard_zero(monkeypatch):
    async def main():
        pool = SqlitePool("mail")
        now_ms = time.time_ns() // 1_000_000
        async with pool.acquire() as conn, conn.cursor() as cursor:
            for op_id, status, age_ms, attempts, outcome in (
                (1, 1, 60_000, 1, RETRY), (2, 1, 90_000, 2, NOT_HERE), (3, 1, ABANDON_AFTER_MS + 60_000, 9, NOT_HERE),
                (4, 1, 30_000, 1, UNKNOWN), (5, 2, ABANDON_AFTER_MS * 2, 9, RETRY),  # 5 号已经终结，不算
            ):
                await cursor.execute(
                    "INSERT INTO mail_asset_op(op_id,player_id,stream,status,attempts,last_outcome,last_reason,created_ms,"
                    "next_attempt_ms,payload) VALUES (%s,%s,5,%s,%s,%s,0,%s,%s,X'00')",
                    (op_id, op_id, status, attempts, outcome, now_ms - age_ms, op_id))
            await conn.commit()

        monkeypatch.setattr("xuanming.asset_metrics.AGE_INTERVAL_SEC", 0.01)
        monkeypatch.setattr("xuanming.asset_metrics.AUDIT_PAGE_ROWS", 2)
        mine = {0, 1}

        async def owned():
            return frozenset(mine)

        def shown(name):
            return {line.split(" ")[0]: float(line.split(" ")[1]) for line in metrics.render().splitlines() if line.startswith(name)}

        async def until(check):
            async with asyncio.timeout(10):
                while not check():
                    await asyncio.sleep(0.01)

        watch = asyncio.create_task(AssetOpMetrics("mail", (5,)).watch_pending(pool, "mail_asset_op", owned))
        rows = 'assetop_pending_rows{service="mail",stream="system_credit",class="%s"}'
        await until(lambda: len(shown("assetop_pending_rows{")) == 4)
        assert shown("assetop_pending_rows{") == {
            rows % name: 1 for name in ("online_retry", "offline", "alert", "abandon_candidate")}
        oldest = shown('assetop_pending_class_oldest_age_seconds{')
        assert 60 <= oldest['assetop_pending_class_oldest_age_seconds{service="mail",stream="system_credit",class="online_retry"}'] < 90
        (age,) = shown("assetop_pending_oldest_age_seconds{").values()
        assert age >= (ABANDON_AFTER_MS + 60_000) / 1000
        mine.discard(0)  # 0 号片归了别的副本：对账的读数一起消失，不留一份旧的
        await until(lambda: not shown("assetop_pending_rows{"))
        watch.cancel()
        await asyncio.gather(watch, return_exceptions=True)

    asyncio.run(main())
