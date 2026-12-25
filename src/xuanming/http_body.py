"""限长读 HTTP 正文，请求与应答两边共用。"""


async def read_limited(stream, limit: int) -> bytes:
    """读到正文结束或超过 limit 为止；返回值比 limit 长就是超限，由调用方拒绝。

    aiohttp 的 ``StreamReader.read(n)`` 只返回已经到达的那一段：正文分几个包到达时，读一次会拿到半截。
    """
    body = bytearray()
    while len(body) <= limit and (chunk := await stream.read(limit + 1 - len(body))):
        body += chunk
    return bytes(body)
