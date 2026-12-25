"""组队实时语音多端签发与撤权器（LiveKit / 微信小游戏 wx.joinVoIPChat / 抖音火山 RTC 001）。

与权威 C++/Go 仓 go/match/internal/team/voice*.go 保持逐字节协议与签名算法一致，纯标准库实现，默认关闭（fail-closed）。
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import os
import secrets
import struct
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from typing import Callable, Mapping

from .errors import ERR_FEATURE_UNAVAILABLE, ERR_INVALID_PARAMETER, ERR_TEAM_INTERNAL

logger = logging.getLogger(__name__)

PLATFORM_UNSPECIFIED = 0
PLATFORM_LIVEKIT = 1
PLATFORM_WECHAT_MINIGAME = 2
PLATFORM_DOUYIN_MINIGAME = 3

VOLC_RTC_VERSION = "001"
VOLC_RTC_APP_ID_LEN = 24
VOLC_PRIV_PUBLISH_STREAM = 0
VOLC_PRIV_PUBLISH_AUDIO = 1
VOLC_PRIV_SUBSCRIBE_STREAM = 4

DEFAULT_TOKEN_TTL_SECONDS = 600
MIN_TOKEN_TTL_SECONDS = 60
MAX_TOKEN_TTL_SECONDS = 3600
MIN_ROOM_SALT_BYTES = 16
HTTP_TIMEOUT_SECONDS = 2.5
WECHAT_REPLY_MAX_BYTES = 16 * 1024
WECHAT_CODE_ERRORS = (40029, 40163)  # code 无效、code 已用过：客户端重新 wx.login 就能好

_ROOM_PREFIX_CHARS = frozenset("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-")


class WechatCodeRejectedError(Exception):
    """客户端交来的登录 code 不能用；其余换取失败都算我们这边的故障。"""


def derive_livekit_http_base(ws_url: str) -> str:
    raw = (ws_url or "").strip().rstrip("/")
    if raw.startswith("wss://"):
        return "https://" + raw[len("wss://") :]
    if raw.startswith("ws://"):
        return "http://" + raw[len("ws://") :]
    return raw


@dataclass(frozen=True)
class TeamVoiceConfig:
    enabled: bool = False
    token_ttl_seconds: int = DEFAULT_TOKEN_TTL_SECONDS
    room_prefix: str = "tv"
    room_salt: str = ""
    livekit_server_url: str = ""
    livekit_http_url: str = ""
    livekit_api_key: str = ""
    livekit_api_secret: str = ""
    wechat_app_id: str = ""
    wechat_app_secret: str = ""
    wechat_api_base: str = "https://api.weixin.qq.com"
    douyin_app_id: str = ""
    douyin_app_key: str = ""

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None, *, production: bool = False) -> TeamVoiceConfig:
        """配了一半的渠道、线上档的弱配置当场报错，不带病起服。"""
        source = os.environ if env is None else env
        enabled_raw = (source.get("TEAM_VOICE_ENABLED") or "").strip().lower()
        if enabled_raw not in ("1", "true", "yes", "on"):
            return cls()
        ttl_raw = (source.get("TEAM_VOICE_TOKEN_TTL_SECONDS") or "").strip()
        ttl = int(ttl_raw) if ttl_raw else DEFAULT_TOKEN_TTL_SECONDS
        if ttl < MIN_TOKEN_TTL_SECONDS or ttl > MAX_TOKEN_TTL_SECONDS:
            raise ValueError(
                f"TEAM_VOICE_TOKEN_TTL_SECONDS must be in [{MIN_TOKEN_TTL_SECONDS}, {MAX_TOKEN_TTL_SECONDS}], got {ttl}"
            )
        config = cls(
            enabled=True,
            token_ttl_seconds=ttl,
            room_prefix=(source.get("TEAM_VOICE_ROOM_PREFIX") or "tv").strip() or "tv",
            room_salt=(source.get("TEAM_VOICE_ROOM_SALT") or "").strip(),
            livekit_server_url=(source.get("TEAM_VOICE_LIVEKIT_SERVER_URL") or "").strip(),
            livekit_http_url=(source.get("TEAM_VOICE_LIVEKIT_HTTP_URL") or "").strip(),
            livekit_api_key=(source.get("TEAM_VOICE_LIVEKIT_API_KEY") or "").strip(),
            livekit_api_secret=(source.get("TEAM_VOICE_LIVEKIT_API_SECRET") or "").strip(),
            wechat_app_id=(source.get("TEAM_VOICE_WECHAT_APP_ID") or "").strip(),
            wechat_app_secret=(source.get("TEAM_VOICE_WECHAT_APP_SECRET") or "").strip(),
            wechat_api_base=(source.get("TEAM_VOICE_WECHAT_API_BASE") or "https://api.weixin.qq.com").strip()
            or "https://api.weixin.qq.com",
            douyin_app_id=(source.get("TEAM_VOICE_DOUYIN_RTC_APP_ID") or "").strip(),
            douyin_app_key=(source.get("TEAM_VOICE_DOUYIN_RTC_APP_KEY") or "").strip(),
        )
        config._validate(production)
        return config

    def _validate(self, production: bool) -> None:
        livekit = (self.livekit_server_url, self.livekit_api_key, self.livekit_api_secret)
        wechat = (self.wechat_app_id, self.wechat_app_secret)
        douyin = (self.douyin_app_id, self.douyin_app_key)
        for name, parts in (("LiveKit", livekit), ("Wechat", wechat), ("Douyin", douyin)):
            if any(parts) and not all(parts):
                raise ValueError(f"team voice {name} is only partly configured")
        if self.douyin_app_id and len(self.douyin_app_id) != VOLC_RTC_APP_ID_LEN:
            raise ValueError(f"TEAM_VOICE_DOUYIN_RTC_APP_ID must be {VOLC_RTC_APP_ID_LEN} characters")
        schemes = ("wss://",) if production else ("wss://", "ws://")
        if self.livekit_server_url and not self.livekit_server_url.startswith(schemes):
            raise ValueError(f"TEAM_VOICE_LIVEKIT_SERVER_URL must start with {' or '.join(schemes)}")
        if production and len(self.room_salt.encode("utf-8")) < MIN_ROOM_SALT_BYTES:
            raise ValueError(f"TEAM_VOICE_ROOM_SALT must be at least {MIN_ROOM_SALT_BYTES} bytes")
        if production and not self.any_provider_usable:
            raise ValueError("TEAM_VOICE_ENABLED needs at least one configured voice provider")

    @property
    def livekit_usable(self) -> bool:
        return bool(self.livekit_server_url.strip() and self.livekit_api_key.strip() and self.livekit_api_secret.strip())

    @property
    def effective_livekit_http_url(self) -> str:
        raw = self.livekit_http_url.strip().rstrip("/")
        return raw if raw else derive_livekit_http_base(self.livekit_server_url)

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
    clean_prefix = "".join(ch for ch in prefix or "" if ch in _ROOM_PREFIX_CHARS)[:16] or "tv"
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


def _sign_hs256_claims(claims: dict[str, object], api_secret: str) -> str:
    header = json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode("utf-8")
    payload = json.dumps(claims, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    b64 = lambda raw: base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")
    signing_input = f"{b64(header)}.{b64(payload)}"
    sig = hmac.new(api_secret.encode("utf-8"), signing_input.encode("ascii"), hashlib.sha256).digest()
    return f"{signing_input}.{b64(sig)}"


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
    return _sign_hs256_claims(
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
        api_secret,
    )


def sign_livekit_admin_jwt(
    *,
    api_key: str,
    api_secret: str,
    room_name: str,
    room_admin: bool,
    now_sec: int,
) -> str:
    grant: dict[str, object] = {"room": room_name}
    if room_admin:
        grant["roomAdmin"] = True
    else:
        grant["roomCreate"] = True
    return _sign_hs256_claims(
        {
            "iss": api_key,
            "jti": secrets.token_hex(8),
            "nbf": now_sec - 5,
            "exp": now_sec + 60,
            "video": grant,
        },
        api_secret,
    )


def sign_wechat_voip_chat(app_id: str, group_id: str, nonce_str: str, time_stamp: int, session_key: str) -> str:
    parts = sorted([app_id, group_id, nonce_str, str(time_stamp)])
    return hmac.new(
        session_key.encode("utf-8"),
        "".join(parts).encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def _default_exchange_wechat_session_key(api_base: str, app_id: str, app_secret: str, code: str) -> str:
    """用小游戏登录 code 换 session_key；换不到返回空串，code 本身不能用抛 ``WechatCodeRejectedError``。"""
    base = (api_base or "https://api.weixin.qq.com").strip().rstrip("/")
    query = urllib.parse.urlencode(
        {
            "appid": app_id,
            "secret": app_secret,
            "js_code": code,
            "grant_type": "authorization_code",
        }
    )
    req = urllib.request.Request(f"{base}/sns/jscode2session?{query}", method="GET")
    try:
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_SECONDS) as resp:
            if resp.status != 200:
                logger.warning("wechat jscode2session failed status=%s", resp.status)
                return ""
            data = json.loads(resp.read(WECHAT_REPLY_MAX_BYTES).decode("utf-8"))
    except Exception as exc:
        logger.warning("wechat jscode2session error=%s", type(exc).__name__)
        return ""
    errcode = int(data.get("errcode") or 0)
    if errcode != 0:
        logger.warning("wechat jscode2session rejected errcode=%s", errcode)
        if errcode in WECHAT_CODE_ERRORS:
            raise WechatCodeRejectedError(errcode)
        return ""
    return str(data.get("session_key") or "").strip()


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

    @property
    def can_revoke_livekit(self) -> bool:
        return self.config.enabled and self.config.livekit_usable and bool(self.config.effective_livekit_http_url)

    def offers(self, platform: int) -> bool:
        """这个渠道开没开；查队伍之前就要答得出来。"""
        usable = {
            PLATFORM_LIVEKIT: self.config.livekit_usable,
            PLATFORM_WECHAT_MINIGAME: self.config.wechat_usable,
            PLATFORM_DOUYIN_MINIGAME: self.config.douyin_usable,
        }
        return self.config.enabled and usable.get(platform, False)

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
        if not self.offers(platform):
            return None, ERR_FEATURE_UNAVAILABLE
        now_sec = int(self.clock())
        ttl_sec = self.config.token_ttl_seconds if self.config.token_ttl_seconds > 0 else DEFAULT_TOKEN_TTL_SECONDS
        expire_at_ms = (now_sec + ttl_sec) * 1000
        room = self.room_name(team_id)
        identity = f"p_{player_id}"
        name = (display_name or "").strip() or identity

        if platform == PLATFORM_LIVEKIT:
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
            code = (minigame_login_code or "").strip()
            if not code or len(code.encode("utf-8")) > 256:
                return None, ERR_INVALID_PARAMETER
            resolver = self.wechat_session_resolver or _default_exchange_wechat_session_key
            try:
                session_key = resolver(
                    self.config.wechat_api_base,
                    self.config.wechat_app_id.strip(),
                    self.config.wechat_app_secret.strip(),
                    code,
                )
            except WechatCodeRejectedError:
                return None, ERR_INVALID_PARAMETER
            if not session_key:
                return None, ERR_TEAM_INTERNAL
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

    def revoke_livekit_participant(self, team_id: int, player_id: int) -> bool:
        if not self.can_revoke_livekit or not team_id or not player_id:
            return False
        room = self.room_name(team_id)
        return self._call_livekit_twirp(
            "/twirp/livekit.RoomService/RemoveParticipant",
            room,
            {"room": room, "identity": f"p_{player_id}"},
            room_admin=True,
        )

    def delete_livekit_room(self, team_id: int) -> bool:
        if not self.can_revoke_livekit or not team_id:
            return False
        room = self.room_name(team_id)
        return self._call_livekit_twirp(
            "/twirp/livekit.RoomService/DeleteRoom",
            room,
            {"room": room},
            room_admin=False,
        )

    def _call_livekit_twirp(self, path: str, room_name: str, payload: dict[str, str], *, room_admin: bool) -> bool:
        admin_token = sign_livekit_admin_jwt(
            api_key=self.config.livekit_api_key.strip(),
            api_secret=self.config.livekit_api_secret.strip(),
            room_name=room_name,
            room_admin=room_admin,
            now_sec=int(self.clock()),
        )
        req = urllib.request.Request(
            f"{self.config.effective_livekit_http_url}{path}",
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {admin_token}",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_SECONDS) as resp:
                return resp.status in (200, 404)
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return True
            logger.warning("livekit twirp revocation failed path=%s room=%s status=%s", path, room_name, exc.code)
            return False
        except Exception as exc:
            logger.warning("livekit twirp revocation error path=%s room=%s err=%s", path, room_name, type(exc).__name__)
            return False
