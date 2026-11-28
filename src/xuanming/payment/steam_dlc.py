"""Steam 透明 DLC 权益核验与发行渠道功能门禁（对齐 Go ``go/payment/internal/channel/steam_dlc.go``）。

1. ``SteamDlcVerifier``（别名 ``SteamDlcChannel``）：调用 Steam Partner Web API
   ``ISteamUser/CheckAppOwnership/v3/`` 核验玩家对透明支持者 DLC（如「留灯院创始支持者典藏包」）
   的归属权与退款撤回状态；由 ``steam-dlc:<app_id>:<steam_id>`` 确定性交易号保证幂等发放与撤回，
   不接入任何外链切支付或非官方通道。
2. ``resolve_distribution_policy``（M-8 零拒审红线）：按发行形态输出权威功能开关，
   ``external_payment_allowed`` 恒为 ``False``，未知发行形态 fail-closed 全关闭。
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from urllib.parse import urlencode

import aiohttp

from .channel_crypto import ChannelHttpClient, HttpTransport, all_digits, parse_rfc3339_ms
from .errors import ChannelCallError, ChannelError
from .model import ChannelPayment, ChannelRevocation

NAME_STEAM_DLC = "steam_dlc"
CHANNEL_STEAM_DLC = NAME_STEAM_DLC

# 对应「留灯院创始支持者典藏包」透明支持者 DLC（0 战力加成）。
FOUNDER_SUPPORTER_DLC_SKU = "sku_steam_founder_lamp_pack"

STEAM_PARTNER_API_BASE = "https://partner.steam-api.com"


@dataclass(frozen=True, slots=True)
class SteamDlcGrantBundle:
    """单个透明 Steam DLC 的固定绑定发放清单（纯外观/便利，0 数值加成）。"""

    sku: str
    dlc_app_id: int
    light_card_season_days: int  # 90 天仙途季享卡（遵守 180 天叠加上限）
    appearance_card_item_id: int  # 3402 绑定角色形象卡
    appearance_card_count: int  # 3 张
    showcase_cosmetic_id: int  # CosmeticShowcase#13「星河初启」限定阵纹
    founder_title_key: str  # 限定称谓「初灯同道」（0 战力）
    price_minor_cny: int  # 参考价 4800 分（¥48）
    price_minor_usd: int  # 参考价 699 分（$6.99）


def default_steam_dlc_catalog(founder_dlc_app_id: int) -> dict[int, SteamDlcGrantBundle]:
    """返回现役 Steam 透明 DLC 清单；未配置正整数 AppID 时返回空字典。"""
    app_id = int(founder_dlc_app_id)
    if app_id <= 0:
        return {}
    return {
        app_id: SteamDlcGrantBundle(
            sku=FOUNDER_SUPPORTER_DLC_SKU,
            dlc_app_id=app_id,
            light_card_season_days=90,
            appearance_card_item_id=3402,
            appearance_card_count=3,
            showcase_cosmetic_id=13,
            founder_title_key="title_founder_lamp",
            price_minor_cny=4800,
            price_minor_usd=699,
        )
    }


@dataclass(frozen=True, slots=True)
class SteamDlcConfig:
    """Steam Partner Web API DLC 归属核验器配置。"""

    publisher_api_key: str
    founder_dlc_app_id: int
    base_url: str = STEAM_PARTNER_API_BASE
    extra_catalog: Mapping[int, SteamDlcGrantBundle] | None = None


@dataclass(frozen=True, slots=True)
class SteamDlcOwnership:
    """Steam DLC 归属核验结果（不可变值对象）。"""

    steam_id: str
    dlc_app_id: int
    owned: bool
    permanent: bool
    purchased_ms: int
    transaction_id: str  # 确定性幂等单号：steam-dlc:<app_id>:<steam_id>
    bundle: SteamDlcGrantBundle
    revoked: bool  # True = 原已核验发放但 Steam 返回 ownsapp=false（触发退款撤回链路）

    def to_payment_or_revocation(
        self, player_id: int, observed_ms: int
    ) -> tuple[ChannelPayment | None, ChannelRevocation | None, bool]:
        """将 Steam DLC 核验结果转成统一支付/撤回事件供 payment/mall 核心消费。"""
        if self.revoked:
            rev = ChannelRevocation(
                transaction_id=self.transaction_id,
                revoked=True,
                observed_ms=int(observed_ms),
                detail="steam_dlc_ownership_revoked",
            )
            return None, rev, False
        if not self.owned:
            return None, None, False
        pay = ChannelPayment(
            transaction_id=self.transaction_id,
            order_id=f"{self.transaction_id}:{int(player_id)}",
            amount_minor=self.bundle.price_minor_cny,
            currency="CNY",
            paid_ms=self.purchased_ms,
            product_id=self.bundle.sku,
            store_priced=True,
        )
        return pay, None, True


class SteamDlcVerifier:
    """Steam Partner Web API ``ISteamUser/CheckAppOwnership/v3/`` 权益核验器。"""

    def __init__(
        self,
        config: SteamDlcConfig,
        *,
        clock_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000,
        session: aiohttp.ClientSession | None = None,
        transport: HttpTransport | None = None,
    ) -> None:
        api_key = config.publisher_api_key.strip()
        if not api_key:
            raise ValueError("steam_dlc: publisher api key is required")
        if int(config.founder_dlc_app_id) <= 0:
            raise ValueError("steam_dlc: founder dlc app id is required")
        base = (config.base_url or STEAM_PARTNER_API_BASE).strip().rstrip("/")
        if not base:
            base = STEAM_PARTNER_API_BASE

        catalog = default_steam_dlc_catalog(int(config.founder_dlc_app_id))
        if config.extra_catalog:
            for app_id, bundle in config.extra_catalog.items():
                aid = int(app_id)
                if aid <= 0 or bundle.dlc_app_id != aid:
                    raise ValueError(f"steam_dlc: invalid catalog entry for dlc app id {app_id}")
                catalog[aid] = bundle

        self._base_url = base
        self._api_key = api_key
        self._catalog: dict[int, SteamDlcGrantBundle] = catalog
        self._sku_to_app_id: dict[str, int] = {b.sku: aid for aid, b in catalog.items()}
        self._clock_ms = clock_ms
        self._http = ChannelHttpClient(session=session, transport=transport)

    @property
    def name(self) -> str:
        return NAME_STEAM_DLC

    @property
    def base_url(self) -> str:
        return self._base_url

    def bundle_for_app_id(self, dlc_app_id: int) -> SteamDlcGrantBundle | None:
        return self._catalog.get(int(dlc_app_id))

    def dlc_app_id_for_sku(self, sku: str) -> int | None:
        return self._sku_to_app_id.get(sku.strip())

    async def close(self) -> None:
        await self._http.close()

    async def verify_ownership(
        self,
        steam_id: str,
        dlc_app_id: int,
        *,
        previously_granted: bool = False,
    ) -> SteamDlcOwnership:
        """向 Steam Partner API 核验指定 SteamID 是否仍持有该 DLC。

        ``previously_granted=True`` 且 Steam 返回 ``ownsapp=false`` 时置 ``revoked=True``，
        驱动调用方走退款回收钩子。
        """
        sid = steam_id.strip()
        if not sid or not all_digits(sid):
            raise ValueError("steam_dlc: steam_id must be numeric")
        aid = int(dlc_app_id)
        bundle = self._catalog.get(aid)
        if bundle is None:
            raise ValueError(f"steam_dlc: unknown dlc app id {aid}")

        query = urlencode({"key": self._api_key, "steamid": sid, "appid": str(aid)})
        endpoint = f"{self._base_url}/ISteamUser/CheckAppOwnership/v3/?{query}"

        resp = await self._http.request("GET", endpoint)
        if resp.status != 200:
            raise ChannelCallError(NAME_STEAM_DLC, "CheckAppOwnership", resp.status, str(resp.status))

        try:
            parsed = json.loads(resp.body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ChannelError(f"steam_dlc: invalid json: {exc}") from exc

        if not isinstance(parsed, dict):
            raise ChannelError("steam_dlc: invalid json: root must be an object")
        ownership = parsed.get("appownership")
        if not isinstance(ownership, dict):
            raise ChannelError("steam_dlc: invalid json: missing appownership object")

        result = ownership.get("result", "")
        if result is not None and not isinstance(result, str):
            raise ChannelError("steam_dlc: invalid json: result must be a string")
        if result and result.lower() != "ok":
            raise ChannelCallError(NAME_STEAM_DLC, "CheckAppOwnership", resp.status, result)

        owns_app = ownership.get("ownsapp", False)
        permanent = ownership.get("permanent", False)
        if not isinstance(owns_app, bool) or not isinstance(permanent, bool):
            raise ChannelError("steam_dlc: invalid json: ownsapp/permanent must be booleans")

        ts_raw = ownership.get("timestamp", "")
        purchased_ms = 0
        if isinstance(ts_raw, str) and ts_raw:
            try:
                purchased_ms = parse_rfc3339_ms(ts_raw)
            except ValueError:
                purchased_ms = 0
        if purchased_ms == 0 and owns_app:
            purchased_ms = int(self._clock_ms())

        tx_id = f"steam-dlc:{aid}:{sid}"
        revoked = bool(previously_granted and not owns_app)
        return SteamDlcOwnership(
            steam_id=sid,
            dlc_app_id=aid,
            owned=owns_app,
            permanent=permanent,
            purchased_ms=purchased_ms,
            transaction_id=tx_id,
            bundle=bundle,
            revoked=revoked,
        )


# 兼容别名
SteamDlcChannel = SteamDlcVerifier


# ---------------------------------------------------------------------------
# M-8 渠道发行形态功能门禁矩阵（零拒审硬红线）
# ---------------------------------------------------------------------------


class DistributionChannel(StrEnum):
    """官方发行形态标识。"""

    WECHAT_MINIGAME_UNLICENSED = "wechat_minigame_unlicensed"
    DOUYIN_MINIGAME_UNLICENSED = "douyin_minigame_unlicensed"
    GLOBAL_IOS = "global_ios"
    GLOBAL_ANDROID = "global_android"
    STEAM_PC = "steam_pc"


DIST_WECHAT_MINIGAME_UNLICENSED = DistributionChannel.WECHAT_MINIGAME_UNLICENSED
DIST_DOUYIN_MINIGAME_UNLICENSED = DistributionChannel.DOUYIN_MINIGAME_UNLICENSED
DIST_GLOBAL_IOS = DistributionChannel.GLOBAL_IOS
DIST_GLOBAL_ANDROID = DistributionChannel.GLOBAL_ANDROID
DIST_STEAM_PC = DistributionChannel.STEAM_PC


@dataclass(frozen=True, slots=True)
class DistributionPolicy:
    """各发行形态的权威功能开关；``external_payment_allowed`` 恒为 False（零外链切支付红线）。"""

    channel: str
    iap_enabled: bool = False
    gifting_enabled: bool = False
    steam_dlc_enabled: bool = False
    rewarded_ad_allowed: bool = False
    external_payment_allowed: bool = False


def resolve_distribution_policy(channel: DistributionChannel | str) -> DistributionPolicy:
    """返回各发行形态的权威功能开关；未知渠道 fail-closed 全部关闭。"""
    ch = str(channel)
    if ch in (DIST_WECHAT_MINIGAME_UNLICENSED, DIST_DOUYIN_MINIGAME_UNLICENSED):
        # 国内无版号小游戏：彻底隐藏全部真钱 IAP、赠礼与 DLC，仅保留受服务端 enabled=0 总控的官方流量主 IAA。
        return DistributionPolicy(
            channel=ch,
            iap_enabled=False,
            gifting_enabled=False,
            steam_dlc_enabled=False,
            rewarded_ad_allowed=True,
            external_payment_allowed=False,
        )
    if ch == DIST_STEAM_PC:
        # Steam PC：允许官方 IAP / 赠礼 / 透明支持者 DLC；彻底禁用全部内置激励广告。
        return DistributionPolicy(
            channel=ch,
            iap_enabled=True,
            gifting_enabled=True,
            steam_dlc_enabled=True,
            rewarded_ad_allowed=False,
            external_payment_allowed=False,
        )
    if ch in (DIST_GLOBAL_IOS, DIST_GLOBAL_ANDROID):
        # 海外官方商店：允许 Apple IAP / Play Billing 与赠礼；禁用 Steam DLC 与一切外链支付。
        return DistributionPolicy(
            channel=ch,
            iap_enabled=True,
            gifting_enabled=True,
            steam_dlc_enabled=False,
            rewarded_ad_allowed=True,
            external_payment_allowed=False,
        )
    return DistributionPolicy(channel=ch)
