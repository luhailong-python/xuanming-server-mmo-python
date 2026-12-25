import pytest

from xuanming import metrics


@pytest.fixture(autouse=True)
def fresh_metrics():
    """指标是整个进程一份，每条用例从零开始数。"""
    for metric in metrics._registry.values():
        metric.reset()
