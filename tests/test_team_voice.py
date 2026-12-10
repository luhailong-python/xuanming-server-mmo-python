"""组队实时语音三端签发器、环境配置、Twirp 撤权与协议对账单元测试。"""

from __future__ import annotations

import base64
import hashlib
import hmac
import http.server
import json
import struct
import threading

import pytest

from xuanming.match.team_voice import (
    PLATFORM_DOUYIN_MINIGAME,
    PLATFORM_LIVEKIT,
    PLATFORM_WECHAT_MINIGAME,
    TeamVoiceConfig,
    TeamVoiceIssuer,
    derive_voice_room_name,
    sign_wechat_voip_chat,
)
from xuanming.protocol import Protocol


def test_wechat_official_vector() -> None:
    sig = sign_wechat_voip_chat(
        "wx20afc706a711eefc",
        "1559129713_672975982",
        "8AP6DT9ybtniUJfb",
        1559129714,
        "gDyVgzwa0mFz9uUP7M6GQQ==",
    )
    assert sig == "b002b824688dd8593a6079e11d8c5e8734fbcb39a6d5906eb347bfbcad79c617"


def test_default_disabled_fail_closed() -> None:
    issuer = TeamVoiceIssuer()
    assert not issuer.supported
    issued, code = issuer.issue(
        platform=PLATFORM_LIVEKIT,
        player_id=1001,
        team_id=500,
        display_name="道友",
        minigame_login_code="",
    )
    assert issued is None
    assert code == 1006


def test_from_env_default_disabled_and_enabled_validation() -> None:
    assert not TeamVoiceConfig.from_env({}).any_provider_usable
    cfg = TeamVoiceConfig.from_env(
        {
            "TEAM_VOICE_ENABLED": "true",
            "TEAM_VOICE_ROOM_SALT": "salt-0123456789abcdef",
            "TEAM_VOICE_LIVEKIT_SERVER_URL": "wss://voice.example.com",
            "TEAM_VOICE_LIVEKIT_API_KEY": "LK_KEY",
            "TEAM_VOICE_LIVEKIT_API_SECRET": "LK_SECRET_0123456789",
        }
    )
    assert cfg.any_provider_usable
    assert cfg.effective_livekit_http_url == "https://voice.example.com"
    with pytest.raises(ValueError):
        TeamVoiceConfig.from_env({"TEAM_VOICE_ENABLED": "true", "TEAM_VOICE_TOKEN_TTL_SECONDS": "15"})


def test_livekit_wechat_douyin_issuers() -> None:
    cfg = TeamVoiceConfig(
        enabled=True,
        token_ttl_seconds=600,
        room_prefix="tv",
        room_salt="salt-0123456789abcdef",
        livekit_server_url="wss://voice.example.com",
        livekit_api_key="LK_KEY",
        livekit_api_secret="LK_SECRET_0123456789",
        wechat_app_id="wx20afc706a711eefc",
        wechat_app_secret="wx-secret",
        douyin_app_id="65ab12cd34ef567890abcdef",
        douyin_app_key="volc-app-key-0123456789",
    )
    issuer = TeamVoiceIssuer(
        config=cfg,
        wechat_session_resolver=lambda _b, _id, _s, code: "gDyVgzwa0mFz9uUP7M6GQQ==" if code == "wx-ok" else "",
        clock=lambda: 1760000000.0,
    )
    assert issuer.supported
    expected_room = derive_voice_room_name("tv", "salt-0123456789abcdef", 777)

    lk_res, lk_code = issuer.issue(
        platform=PLATFORM_LIVEKIT,
        player_id=1001,
        team_id=777,
        display_name="清风",
        minigame_login_code="",
    )
    assert lk_code == 0 and lk_res is not None
    lk = lk_res["livekit"]
    assert lk["room_name"] == expected_room
    assert lk["participant_identity"] == "p_1001"
    p0, p1, p2 = lk["access_token"].split(".")
    expected_sig = base64.urlsafe_b64encode(
        hmac.new(b"LK_SECRET_0123456789", f"{p0}.{p1}".encode("ascii"), hashlib.sha256).digest()
    ).rstrip(b"=").decode("ascii")
    assert p2 == expected_sig
    claims = json.loads(base64.urlsafe_b64decode(p1 + "=" * (-len(p1) % 4)))
    assert claims["video"]["canPublishData"] is False
    assert claims["video"]["canPublishSources"] == ["microphone"]

    wx_res, wx_code = issuer.issue(
        platform=PLATFORM_WECHAT_MINIGAME,
        player_id=1001,
        team_id=777,
        display_name="清风",
        minigame_login_code="wx-ok",
    )
    assert wx_code == 0 and wx_res is not None
    wx = wx_res["wechat"]
    assert wx["signature"] == sign_wechat_voip_chat(
        "wx20afc706a711eefc", wx["group_id"], wx["nonce_str"], wx["time_stamp"], "gDyVgzwa0mFz9uUP7M6GQQ=="
    )

    dy_res, dy_code = issuer.issue(
        platform=PLATFORM_DOUYIN_MINIGAME,
        player_id=1001,
        team_id=777,
        display_name="清风",
        minigame_login_code="",
    )
    assert dy_code == 0 and dy_res is not None
    dy = dy_res["douyin"]
    token = dy["token"]
    assert token.startswith("00165ab12cd34ef567890abcdef")
    raw = base64.b64decode(token[27:])
    msg_len = struct.unpack_from("<H", raw, 0)[0]
    msg = raw[2 : 2 + msg_len]
    sig_len = struct.unpack_from("<H", raw, 2 + msg_len)[0]
    sig = raw[4 + msg_len : 4 + msg_len + sig_len]
    assert sig == hmac.new(b"volc-app-key-0123456789", msg, hashlib.sha256).digest()


def test_livekit_twirp_revocation_and_wechat_http_exchange() -> None:
    seen: list[str] = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            seen.append(self.path)
            auth = self.headers.get("Authorization", "")
            assert auth.startswith("Bearer ")
            length = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(length)
            status = 404 if self.path.endswith("DeleteRoom") else 200
            self.send_response(status)
            self.end_headers()
            if status == 200:
                self.wfile.write(b"{}")

        def do_GET(self) -> None:
            seen.append(self.path.split("?", 1)[0])
            body = json.dumps({"session_key": "gDyVgzwa0mFz9uUP7M6GQQ==", "openid": "o_1"}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{port}"
        issuer = TeamVoiceIssuer(
            config=TeamVoiceConfig(
                enabled=True,
                room_salt="salt-0123456789abcdef",
                livekit_server_url=f"ws://127.0.0.1:{port}",
                livekit_http_url=base,
                livekit_api_key="LK_KEY",
                livekit_api_secret="LK_SECRET_0123456789",
                wechat_app_id="wx20afc706a711eefc",
                wechat_app_secret="wx-secret",
                wechat_api_base=base,
            ),
            clock=lambda: 1760000000.0,
        )
        assert issuer.revoke_livekit_participant(99, 1002)
        assert issuer.delete_livekit_room(99)
        wx_res, wx_code = issuer.issue(
            platform=PLATFORM_WECHAT_MINIGAME,
            player_id=1002,
            team_id=99,
            display_name="清风",
            minigame_login_code="code-1",
        )
        assert wx_code == 0 and wx_res is not None
        assert "/twirp/livekit.RoomService/RemoveParticipant" in seen
        assert "/twirp/livekit.RoomService/DeleteRoom" in seen
        assert "/sns/jscode2session" in seen
    finally:
        server.shutdown()
        server.server_close()


def test_python_contract_contains_team_voice_message_id_604() -> None:
    proto = Protocol()
    assert proto.message_ids["ClientPlayerTeamRequestTeamVoiceToken"] == 604
    msg = proto.message("teampb.RequestTeamVoiceTokenRequest", expected_team_id=1, platform=PLATFORM_LIVEKIT)
    assert msg.expected_team_id == 1
    view = proto.message("teampb.TeamView", voice_supported=True)
    assert view.voice_supported is True
