"""gRPC 富错误里的 ``google.rpc.RetryInfo``：服务端随拒绝告诉调用方「过多久再来」。

线上形状与 Go ``status.WithDetails(&errdetails.RetryInfo{...})`` 相同，两边可以互相解析。只用到两条消息，
所以就地描述它们，不为此引入 googleapis-common-protos 与 grpcio-status 两个依赖。
"""

from __future__ import annotations

import grpc
from google.protobuf import any_pb2, descriptor_pb2, descriptor_pool, duration_pb2, message_factory
from google.protobuf.message import DecodeError

_TRAILER_KEY = "grpc-status-details-bin"
_RETRY_INFO = "google.rpc.RetryInfo"


def _message_types():
    pool = descriptor_pool.DescriptorPool()
    for module in (any_pb2, duration_pb2):
        pool.AddSerializedFile(module.DESCRIPTOR.serialized_pb)
    field = descriptor_pb2.FieldDescriptorProto
    file = descriptor_pb2.FileDescriptorProto(
        name="xuanming/google_rpc_retry.proto", package="google.rpc", syntax="proto3",
        dependency=[any_pb2.DESCRIPTOR.name, duration_pb2.DESCRIPTOR.name],
    )
    status = file.message_type.add(name="Status")
    status.field.add(name="code", number=1, type=field.TYPE_INT32, label=field.LABEL_OPTIONAL)
    status.field.add(name="message", number=2, type=field.TYPE_STRING, label=field.LABEL_OPTIONAL)
    status.field.add(name="details", number=3, type=field.TYPE_MESSAGE, label=field.LABEL_REPEATED,
                     type_name=".google.protobuf.Any")
    retry = file.message_type.add(name="RetryInfo")
    retry.field.add(name="retry_delay", number=1, type=field.TYPE_MESSAGE, label=field.LABEL_OPTIONAL,
                    type_name=".google.protobuf.Duration")
    pool.AddSerializedFile(file.SerializeToString())
    return tuple(
        message_factory.GetMessageClass(pool.FindMessageTypeByName(name)) for name in ("google.rpc.Status", _RETRY_INFO)
    )


_Status, _RetryInfo = _message_types()


def retry_info_trailer(code: grpc.StatusCode, detail: str, delay_sec: float) -> tuple[tuple[str, bytes], ...]:
    """随 ``context.abort(code, detail, trailing_metadata=...)`` 一起发回的重试间隔。"""
    info = _RetryInfo()
    info.retry_delay.FromMilliseconds(int(delay_sec * 1000))
    status = _Status(code=code.value[0], message=detail)
    status.details.add().Pack(info)
    return ((_TRAILER_KEY, status.SerializeToString()),)


def retry_delay_sec(error: BaseException) -> float:
    """取拒绝里建议的重试间隔（秒）；没带、解析不了或不大于 0 都是 0。它来自别的服务，调用方要自己钳上限。"""
    trailing_metadata = getattr(error, "trailing_metadata", None)
    for key, value in (trailing_metadata() if callable(trailing_metadata) else None) or ():
        if key != _TRAILER_KEY:
            continue
        info = _RetryInfo()
        try:
            for item in _Status.FromString(value).details:
                if item.Unpack(info):
                    return max(0.0, info.retry_delay.seconds + info.retry_delay.nanos / 1e9)
        except DecodeError:
            return 0.0
    return 0.0
