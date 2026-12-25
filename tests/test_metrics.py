"""共用指标模块：文本格式、标签校验、端口口径与 /metrics 口。"""

import asyncio
import logging
import socket
from pathlib import Path

import aiohttp
import pytest

from xuanming import metrics
from xuanming.__main__ import ROLES, SERVICES, with_metrics
from xuanming.settings import Settings


@pytest.fixture(autouse=True)
def scratch_registry(monkeypatch):
    monkeypatch.setattr(metrics, "_registry", dict(metrics._registry))
    monkeypatch.setattr(metrics, "_collectors", list(metrics._collectors))


def test_text_format_matches_what_prometheus_parses():
    metrics._registry.clear()
    metrics._collectors.clear()
    calls = metrics.Counter("calls_total", 'Calls \\ by "result"\nper op.', {"op": ("read",), "result": ("ok", "error")})
    calls.inc(op="read", result="ok")
    calls.inc(2.5, op='we"ird\\\n', result="ok")
    metrics.Gauge("depth", "Depth.").set(3)
    metrics.Gauge("unused", "Unused.")
    seconds = metrics.Histogram("work_seconds", "Work.", ("op",), (0.1, 1))
    for value in (0.1, 0.5, 7):
        seconds.observe(value, op="read")
    metrics.LoopClock("round_unixtime", "Round.")
    assert metrics.render() == (
        '# HELP calls_total Calls \\\\ by "result"\\nper op.\n# TYPE calls_total counter\n'
        'calls_total{op="read",result="error"} 0\n'  # 已知的标签取值先补 0，第一次出事 increase() 才看得到
        'calls_total{op="read",result="ok"} 1\n'
        'calls_total{op="we\\"ird\\\\\\n",result="ok"} 2.5\n'
        "# HELP depth Depth.\n# TYPE depth gauge\ndepth 3\n"
        "# HELP unused Unused.\n# TYPE unused gauge\n"  # 没设过就没有序列
        "# HELP work_seconds Work.\n# TYPE work_seconds histogram\n"
        'work_seconds_bucket{op="read",le="0.1"} 1\nwork_seconds_bucket{op="read",le="1"} 2\n'
        'work_seconds_bucket{op="read",le="+Inf"} 3\nwork_seconds_sum{op="read"} 7.6\nwork_seconds_count{op="read"} 3\n'
        "# HELP round_unixtime Round.\n# TYPE round_unixtime gauge\n"  # 循环没起就没有序列
    )


def test_labels_and_names_are_checked():
    counter = metrics.Counter("checked_total", "Checked.", ("result",))
    for labels in ({}, {"result": "ok", "player_id": 5}, {"reason": "ok"}):
        with pytest.raises(ValueError):
            counter.inc(**labels)
    for name in ("checked_total", "Bad-Name", "9lives"):
        with pytest.raises(ValueError):
            metrics.Gauge(name, "again")


def test_a_broken_collector_does_not_hide_the_other_metrics(caplog):
    gauge = metrics.Gauge("collected", "Collected.")
    metrics.on_scrape(lambda: 1 / 0)
    metrics.on_scrape(lambda: gauge.set(9))
    assert "collected 9\n" in metrics.render() and "ZeroDivisionError" in caplog.text


def test_a_collector_goes_away_with_its_node():
    gauge = metrics.Gauge("collected", "Collected.")

    class Node:
        def collect(self):
            gauge.set(9)

    node = Node()
    metrics.on_scrape(node.collect)
    metrics.on_scrape(lambda: "battle_rooms 2\n")  # 战斗节点自己拼好的文本原样接在后面
    assert "collected 9\n" in metrics.render() and metrics.render().endswith("\nbattle_rooms 2\n")
    gauge.set(1)
    del node
    assert "collected 1\n" in metrics.render()


def test_listen_address_follows_the_go_and_cpp_settings():
    configured = {"match": ":9170", "mail": "127.0.0.1:9240", "db": ""}
    assert metrics.listen_address("match", configured, {}) == ("0.0.0.0", 9170)
    assert metrics.listen_address("mail", configured, {}) == ("127.0.0.1", 9240)
    assert metrics.listen_address("db", configured, {}) is None and metrics.listen_address("rank", configured, {}) is None
    assert metrics.listen_address("match", configured, {"MMORPG_METRICS_PORT": "9101"}) == ("0.0.0.0", 9101)
    for port in ("0", "65536", "-1", "http", "1.5"):
        with pytest.raises(ValueError):
            metrics.listen_address("match", configured, {"MMORPG_METRICS_PORT": port})
    with pytest.raises(ValueError):
        metrics.listen_address("match", {"match": "9170"}, {})


def test_every_service_process_gets_an_exporter_before_its_work_starts(monkeypatch):
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    monkeypatch.delenv("MMORPG_METRICS_PORT", raising=False)
    seen = {}

    async def work():
        async def scrape():
            async with aiohttp.ClientSession() as http, http.get(f"http://127.0.0.1:{port}/metrics") as response:
                assert response.content_type == "text/plain"
                return await response.text()

        seen["before"] = await scrape()
        # 后台循环兜住的程序错误、没人接的任务异常都算；连不上之类的运行期故障不算。
        for name, error in (("xuanming.rank.reward", TypeError("bug")), ("asyncio", OSError("lost")), ("xuanming.db.node", OSError())):
            logging.getLogger(name).error("round failed", exc_info=error)
        seen["after"] = await scrape()

    asyncio.run(with_metrics("rank", Settings(metrics_listen_addr={"rank": f"127.0.0.1:{port}"}), work))
    assert "process_start_time_seconds " in seen["before"] and "safego_panic_total{" not in seen["before"]
    assert 'safego_panic_total{point="xuanming.rank.reward"} 1\n' in seen["after"]
    assert 'safego_panic_total{point="asyncio"} 1\n' in seen["after"] and "xuanming.db.node" not in seen["after"]
    logging.getLogger("late").error("round failed", exc_info=TypeError())
    assert metrics.CRASHES.value(point="late") == 0  # 停掉之后不再挂在日志上


def test_a_loop_that_waits_on_the_stop_signal_is_timed_every_round(monkeypatch):
    clock = metrics.LoopClock("loop_last_run_unixtime", "Loop.", ("point",))
    now = [1000]
    monkeypatch.setattr(metrics.time, "time", lambda: now[0])

    async def main():
        stop, seen = asyncio.Event(), []

        async def loop(stop_event):
            while not stop_event.is_set():
                seen.append(clock.value(point="sweep"))
                now[0] += 60
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=0.001)
                except TimeoutError:
                    pass
                if len(seen) == 3:
                    stop.set()

        await loop(clock.following(stop, point="sweep"))
        assert seen == [1000, 1060, 1120]  # 起来时先记一次，之后每轮做完记一次

    asyncio.run(main())


def test_the_sample_config_names_real_services_and_a_misspelled_one_is_refused():
    async def never():
        raise AssertionError("started")

    sample = Settings.load(Path(__file__).parents[1] / "config" / "cluster.example.toml").metrics_listen_addr
    assert set(sample) <= {*SERVICES, *ROLES} and all(metrics.listen_address(name, sample, {}) for name in sample)
    with pytest.raises(ValueError, match="unknown services"):
        asyncio.run(with_metrics("rank", Settings(metrics_listen_addr={"rnak": ":9250"}), never))


def test_no_exporter_unless_a_port_is_configured(monkeypatch):
    monkeypatch.delenv("MMORPG_METRICS_PORT", raising=False)
    ran = []

    async def work():
        ran.append(len(logging.getLogger().handlers))

    before = len(logging.getLogger().handlers)
    asyncio.run(with_metrics("rank", Settings(), work))
    assert ran == [before]
