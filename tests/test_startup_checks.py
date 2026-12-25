"""启动门槛：可打开文件数与本机时钟。"""

import asyncio
import email.utils
import time

import pytest
from aiohttp import web

from xuanming import metrics
from xuanming.ops import startup_checks
from xuanming.ops.startup_checks import CLOCK_MODE_ENV, OPEN_FILE_MODE_ENV, check_clock, clock_offset, judge_clock, raise_open_file_limit

UNLIMITED = -1


class Limits:
    """``resource`` 模块里用到的几样；Windows 上没有这个模块。"""

    RLIMIT_NOFILE, RLIM_INFINITY = 7, UNLIMITED

    def __init__(self, soft: int, hard: int, *, locked: bool = False) -> None:
        self.soft, self.hard, self.locked = soft, hard, locked

    def getrlimit(self, _which):
        return self.soft, self.hard

    def setrlimit(self, _which, limits):
        if self.locked:
            raise ValueError("not allowed to raise maximum limit")
        self.soft, hard = limits
        assert hard == self.hard  # 硬上限不动


@pytest.fixture
def limits(monkeypatch):
    def install(*args, **kwargs) -> Limits:
        fake = Limits(*args, **kwargs)
        monkeypatch.setattr(startup_checks, "resource", fake)
        return fake

    return install


def exempted() -> bool | None:
    for line in metrics.render().splitlines():
        if line.startswith("cpp_node_open_file_limit_exempted "):
            return line.endswith(" 1")
    return None


@pytest.mark.parametrize("before, hard, after", [
    (1024, 524_288, 524_288),
    (1024, UNLIMITED, 1_048_576),  # 「不限」只抬到这里，免得有代码按上限分配数组
    (2_000_000, UNLIMITED, 2_000_000),  # 只抬不降
])
def test_the_soft_limit_is_raised_for_every_service(limits, before, hard, after):
    fake = limits(before, hard)
    raise_open_file_limit("mail", environ={})
    assert fake.soft == after and exempted() is None  # 没有客户端口的服务不判，也不报这两个指标


def test_a_node_starts_only_when_its_connection_cap_fits(limits):
    fake = limits(1024, 24_096)
    raise_open_file_limit("gate", 20_000, {})
    assert fake.soft == 24_096 and exempted() is False
    for mode in ("", "enforce", "Warn"):  # 开关拼错不能意外放行
        limits(1024, 24_095)
        with pytest.raises(RuntimeError, match="required=24096 .*soft=24095"):
            raise_open_file_limit("gate", 20_000, {OPEN_FILE_MODE_ENV: mode})
    limits(1024, 524_288, locked=True)
    with pytest.raises(RuntimeError, match="soft=1024 .*raise=failed"):
        raise_open_file_limit("scene", 0, {})


def test_an_operator_may_start_a_short_node_but_it_stays_visible(limits, caplog):
    limits(1024, 4096)
    raise_open_file_limit("battle", 4096, {OPEN_FILE_MODE_ENV: "warn"})
    assert exempted() is True and "exemption active" in caplog.text


def test_a_clock_far_off_keeps_the_service_from_starting(caplog):
    judge_clock("login", -30, "")
    for offset in (30.5, -31):
        for mode in ("", "off", "WARN"):
            with pytest.raises(RuntimeError, match="login refuses to start"):
                judge_clock("login", offset, mode)
    judge_clock("login", 3600, "warn")
    assert f"{CLOCK_MODE_ENV}=warn" in caplog.text


def test_the_reference_clock_is_read_from_any_response():
    async def exercise():
        async def answer(request):
            behind = int(request.query["behind"])
            return web.Response(status=401, headers={"Date": email.utils.formatdate(time.time() - behind, usegmt=True)})

        app = web.Application()
        app.router.add_get("/version", answer)
        runner = web.AppRunner(app)
        await runner.setup()
        try:
            await web.TCPSite(runner, "127.0.0.1", 0).start()
            url = f"http://127.0.0.1:{runner.addresses[0][1]}/version?behind="
            assert abs(await clock_offset(url + "0")) < 2
            assert abs(await clock_offset(url + "3600") - 3600) < 2
        finally:
            await runner.cleanup()

    asyncio.run(exercise())


def test_no_reference_means_no_check(caplog):
    asyncio.run(check_clock("login", {}))  # 不在 Kubernetes 里
    assert not caplog.records
    # 集群里却读不到参照：只告警，不拿 API server 的一次抖动拦住整批重启。
    asyncio.run(check_clock("login", {"KUBERNETES_SERVICE_HOST": "127.0.0.1", "KUBERNETES_SERVICE_PORT": "1"}))
    assert "clock check skipped" in caplog.text
