"""交易状态视图契约，与 C++ 仓 docs/design/jubaozhai-rmb-consignment-plan.md §3.13 对齐。

1. 商城寄售 state 全集都能通过 parse_rmb_listing_view，包括 FORFEITED（人工处理没收收入后的终态）；不认识的 state 拒绝。
2. 拍品与盘口挂单的视图带 order_state（合同 status）：走到 done 时客户端靠它区分成交与退回。
   不能看 highest_bidder 猜：人工作废拍卖、交付失败整单退回之后，出价人还在，拍品却已退回。
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from xuanming.protocol import Protocol
from xuanming.trade import COMMERCE_CANCELLED, COMMERCE_SETTLED, TradeService
from xuanming.trade.errors import StoreUnavailableError
from xuanming.trade.mall_adapter import parse_rmb_listing_view

PROTOCOL = Protocol()


def _mall_listing(state: str) -> dict:
    return {
        "listingId": "7",
        "sellerPlayerId": "11",
        "marketZone": 1,
        "assetKind": "ITEMS",
        "title": "寄售",
        "priceFen": 100,
        "feeBps": 500,
        "noticeEndMs": 1,
        "saleEndMs": 2,
        "state": state,
        "phase": state,
    }


@pytest.mark.parametrize("state", ["LISTED", "LOCKED", "SOLD", "RETURNING", "RETURNED", "MANUAL", "FORFEITED"])
def test_rmb_listing_view_accepts_every_mall_state(state):
    assert parse_rmb_listing_view(PROTOCOL, _mall_listing(state)).state == state


def test_rmb_listing_view_rejects_unknown_state():
    with pytest.raises(StoreUnavailableError):
        parse_rmb_listing_view(PROTOCOL, _mall_listing("SUSPENDED"))


@pytest.mark.parametrize(
    "status, enum_name",
    [(COMMERCE_SETTLED, "COMMERCE_ORDER_STATE_SETTLED"), (COMMERCE_CANCELLED, "COMMERCE_ORDER_STATE_CANCELLED")],
)
def test_lot_and_market_views_carry_order_state_so_done_shows_its_outcome(status, enum_name):
    want = PROTOCOL.pool.FindEnumTypeByName("trade.CommerceOrderState").values_by_name[enum_name].number
    workflow = PROTOCOL.message("trade.TradeCommerceWorkflow", stage="done", highest_bidder=9, highest_bid=500).SerializeToString()
    views = SimpleNamespace(protocol=PROTOCOL)  # 两个视图方法只用到 self.protocol

    lot = TradeService._lot_view(
        views, PROTOCOL.message("trade.TradeCommerceRecord", commerce_id=7, kind=5, status=status, workflow_proto=workflow)
    )
    assert lot.state == "done"
    assert lot.order_state == want

    market = TradeService._market_view(
        views,
        PROTOCOL.message(
            "trade.TradeCommerceRecord", commerce_id=8, kind=4, status=status, quantity=10, filled_quantity=3, workflow_proto=workflow
        ),
    )
    assert market.state == "done"
    assert market.order_state == want
