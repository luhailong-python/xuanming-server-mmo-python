"""一条客户端连接的来源环境：公网来源地址与设备摘要（对照 C++ client_origin.h）。

验票通过时各算一次存进会话，随 SessionDetails 交给业务服务做风控比对，gate 自己不据此做判断。
"""

import hashlib
import ipaddress

from ..transport.accept_admission import public_ip


def public_address(text: str) -> str:
    """公网地址写成可以直接比相等的文本，不是公网地址返回空。

    IPv6 只留前 64 位：同一个家里每台设备的 IPv6 都不同，逐字比永远不等。IPv4 映射地址按 IPv4 算。
    """
    address = public_ip(text)
    if address is None:
        return ""
    return str(address if address.version == 4 else ipaddress.IPv6Address(int(address) >> 64 << 64))


def source_address(writer) -> str:
    """玩家的公网来源地址，看不到时返回空。

    TCP 对端自己就是公网地址时，客户端是直接连过来的，X-Forwarded-For 是他自己写的，不看；对端是内网地址时隔着代理
    （小游戏的边缘 nginx），取代理写下的最后一段。
    """
    websocket = getattr(writer, "websocket", None)
    peer = websocket.remote_address if websocket is not None else writer.get_extra_info("peername")
    hops = websocket.request.headers.get_all("X-Forwarded-For") if websocket is not None else ()
    return public_address(peer[0] if peer else "") or public_address(hops[-1].rsplit(",", 1)[-1].strip() if hops else "")


def device_digest(device_id: str) -> str:
    """客户端自报的设备标识的摘要；业务只需要知道是不是同一台设备，用不着原文。没报返回空。"""
    return hashlib.sha256(device_id.encode()).hexdigest()[:32] if device_id else ""
