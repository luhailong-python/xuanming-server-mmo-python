"""组队实时语音多端签发器（LiveKit / 微信小游戏 wx.joinVoIPChat / 抖音火山 RTC 001）。

与权威 C++/Go 仓 go/match/internal/team/voice*.go 保持逐字节协议与签名算法一致，纯标准库实现，默认关闭（fail-closed）。
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import secrets
import struct
import time
from dataclasses import dataclass, field
from typing import Callable

PLATFORM_UNSPECIFIED = 0
PLATFORM_LIVEKIT = 1
PLATFORM_WECHAT_MINIGAME = 2
PLATFORM_DOUYIN_MINIGAME = 3

VOLC_RTC_VERSION = "001"
VOLC_RTC_APP_ID_LEN = 24
VOLC_PRIV_PUBLISH_STREAM = 0
VOLC_PRIV_PUBLISH_AUDIO = 1
VOLC_PRIV_SUBSCRIBE_STREAM = 4


@dataclass(frozen=True)
class TeamVoiceConfig:
    enabled: bool = False
    token_ttl_seconds: int = 600
    room_prefix: str = "tv"
    room_salt: str = ""
    livekit_server_url: str = ""
    livekit_api_key: str = ""
    livekit_api_secret: str = ""
    wechat_app_id: str = ""
    wechat_app_secret: str = ""
    wechat_api_base: str = "https://api.weixin.qq.com"
    douyin_app_id: str = ""
    douyin_app_key: str = ""

    @property
    def livekit_usable(self) -> bool:
        return bool(self.livekit_server_url.strip() and self.livekit_api_key.strip() and self.livekit_api_secret.strip())

    @property
    def wechat_usable(self) -> bool:
        return bool(self.wechat_app_id.strip() and self.wechat_app_secret.strip())

    @property
    def douyin_usable(self) -> bool:
        return len(self.douyin_app_id.strip()) == VOLC_RTC_APP_ID_LEN and bool(self.douyin_app_key.strip())

    @property
    def any_provider_usable(self) -> bool:
        return self.enabled and (self.livekit_usable or self.wechat_usable or self.douyin_usable)


def derive_voice_room_name(prefix: str, salt: str, team_id: int) -> str:
    clean_prefix = "".join(ch for ch in (prefix or "").strip() if ch.isalnum() or ch in "_-")[:16] or "tv"
    base = f"{clean_prefix}_{team_id}"
    trimmed_salt = (salt or "").strip()
    if not trimmed_salt:
        return base
    digest = hmac.new(
        trimmed_salt.encode("utf-8"),
        f"team-voice-room:v1:{team_id}".encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()[:12]
    return f"{base}_{digest}"


def sign_livekit_hs256_jwt(
    *,
    api_key: str,
    api_secret: str,
    room_name: str,
    identity: str,
    display_name: str,
    now_sec: int,
    ttl_sec: int,
) -> str:
    header = json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode("utf-8")
    payload = json.dumps(
        {
            "iss": api_key,
            "sub": identity,
            "jti": secrets.token_hex(12),
            "nbf": now_sec - 5,
            "exp": now_sec + ttl_sec,
            "name": display_name,
            "video": {
                "room": room_name,
                "roomJoin": True,
                "canPublish": True,
                "canSubscribe": True,
                "canPublishData": False,
                "canPublishSources": ["microphone"],
            },
        },
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    b64 = lambda raw: base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")
    signing_input = f"{b64(header)}.{b64(payload)}"
    sig = hmac.new(api_secret.encode("utf-8"), signing_input.encode("ascii"), hashlib.sha256).digest()
    return f"{signing_input}.{b64(sig)}"


def sign_wechat_voip_chat(app_id: str, group_id: str, nonce_str: str, time_stamp: int, session_key: str) -> str:
    parts = sorted([app_id, group_id, nonce_str, str(time_stamp)])
    return hmac.new(
        session_key.encode("utf-8"),
        "".join(parts).encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def _pack_volc_bytes(data: bytes) -> bytes:
    return struct.pack("<H", len(data)) + data


def sign_volc_rtc_token_001(
    *,
    app_id: str,
    app_key: str,
    room_id: str,
    user_id: str,
    nonce: int,
    issued_at: int,
    expire_at: int,
) -> str:
    if len(app_id) != VOLC_RTC_APP_ID_LEN or not app_key or not room_id or not user_id:
        raise ValueError("invalid volc rtc token parameters")
    privileges = {
        VOLC_PRIV_PUBLISH_STREAM: expire_at,
        VOLC_PRIV_PUBLISH_AUDIO: expire_at,
        VOLC_PRIV_SUBSCRIBE_STREAM: expire_at,
    }
    msg = bytearray()
    msg.extend(struct.pack("<III", nonce & 0xFFFFFFFF, issued_at & 0xFFFFFFFF, expire_at & 0xFFFFFFFF))
    msg.extend(_pack_volc_bytes(room_id.encode("utf-8")))
    msg.extend(_pack_volc_bytes(user_id.encode("utf-8")))
    keys = sorted(privileges.keys())
    msg.extend(struct.pack("<H", len(keys)))
    for k in keys:
        msg.extend(struct.pack("<HI", k, privileges[k] & 0xFFFFFFFF))
    raw_msg = bytes(msg)
    sig = hmac.new(app_key.encode("utf-8"), raw_msg, hashlib.sha256).digest()
    content = _pack_volc_bytes(raw_msg) + _pack_volc_bytes(sig)
    return VOLC_RTC_VERSION + app_id + base64.b64encode(content).decode("ascii")


@dataclass
class TeamVoiceIssuer:
    config: TeamVoiceConfig = field(default_factory=TeamVoiceConfig)
    wechat_session_resolver: Callable[[str, str, str, str], str] | None = None
    clock: Callable[[], float] = time.time

    @property
    def supported(self) -> bool:
        return self.config.any_provider_usable

    def room_name(self, team_id: int) -> str:
        return derive_voice_room_name(self.config.room_prefix, self.config.room_salt, team_id)

    def issue(
        self,
        *,
        platform: int,
        player_id: int,
        team_id: int,
        display_name: str,
        minigame_login_code: str,
    ) -> tuple[dict[str, object] | None, int]:
        if not self.supported:
            return None, 1006  # kFeatureUnavailable
        now_sec = int(self.clock())
        ttl_sec = self.config.token_ttl_seconds if self.config.token_ttl_seconds > 0 else 600
        expire_at_ms = (now_sec + ttl_sec) * 1000
        room = self.room_name(team_id)
        identity = f"p_{player_id}"
        name = (display_name or "").strip() or identity

        if platform == PLATFORM_LIVEKIT:
            if not self.config.livekit_usable:
                return None, 1006
            token = sign_livekit_hs256_jwt(
                api_key=self.config.livekit_api_key.strip(),
                api_secret=self.config.livekit_api_secret.strip(),
                room_name=room,
                identity=identity,
                display_name=name,
                now_sec=now_sec,
                ttl_sec=ttl_sec,
            )
            return {
                "expire_at_ms": expire_at_ms,
                "livekit": {
                    "server_url": self.config.livekit_server_url.strip(),
                    "room_name": room,
                    "participant_identity": identity,
                    "access_token": token,
                },
            }, 0

        if platform == PLATFORM_WECHAT_MINIGAME:
            if not self.config.wechat_usable:
                return None, 1006
            code = (minigame_login_code or "").strip()
            if not code or len(code) > 256:
                return None, 1005  # kInvalidParameter
            resolver = self.wechat_session_resolver
            if resolver is None:
                return None, 4030  # kTeamInternal
            session_key = resolver(
                self.config.wechat_api_base,
                self.config.wechat_app_id.strip(),
                self.config.wechat_app_secret.strip(),
                code,
            )
            if not session_key:
                return None, 1005
            nonce = secrets.token_hex(16)
            sig = sign_wechat_voip_chat(self.config.wechat_app_id.strip(), room, nonce, now_sec, session_key)
            return {
                "expire_at_ms": expire_at_ms,
                "wechat": {
                    "group_id": room,
                    "nonce_str": nonce,
                    "time_stamp": now_sec,
                    "signature": sig,
                },
            }, 0

        if platform == PLATFORM_DOUYIN_MINIGAME:
            if not self.config.douyin_usable:
                return None, 1006
            nonce = int.from_bytes(os.urandom(4), "little")
            token = sign_volc_rtc_token_001(
                app_id=self.config.douyin_app_id.strip(),
                app_key=self.config.douyin_app_key.strip(),
                room_id=room,
                user_id=identity,
                nonce=nonce,
                issued_at=now_sec,
                expire_at=now_sec + ttl_sec,
            )
            return {
                "expire_at_ms": expire_at_ms,
                "douyin": {
                    "app_id": self.config.douyin_app_id.strip(),
                    "channel_id": room,
                    "user_id": identity,
                    "token": token,
                },
            }, 0

        return None, 1005
