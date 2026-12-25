"""客户端口用例共用的小工具。"""

import asyncio
from contextlib import suppress

from xuanming.transport import read_packet


async def refused(reader, writer) -> bool:
    """连接一个包都没收到就断了。被拒的连接以 RST 断开，读和关都可能报连接重置。"""
    try:
        return await read_packet(reader) is None
    except ConnectionError:
        return True
    finally:
        writer.close()
        with suppress(ConnectionError):
            await writer.wait_closed()


async def until(condition) -> None:
    async with asyncio.timeout(3):
        while not condition():
            await asyncio.sleep(0.005)
