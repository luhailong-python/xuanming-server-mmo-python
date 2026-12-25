"""运维工具 ``xuanming.ops.table_sync`` 单元测试（建表工具见 test_schemamigrate.py）。"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import tarfile
from pathlib import Path

import pytest

from xuanming.data.config_tables import ConfigTables
from xuanming.ops.table_sync import (
    BUNDLE_MANIFEST_FILENAME,
    DESCRIPTOR_FILENAME,
    POINTER_FILENAME,
    TablePointer,
    TableSyncError,
    is_lower_hex,
    object_key,
    object_sha256_key,
    pack_bundle,
    read_pointer,
    verify_and_unpack,
    verify_bundle,
    write_pointer,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
TABLES_DIR = REPO_ROOT / "src" / "xuanming" / "data" / "tables"
DESCRIPTORS_FILE = REPO_ROOT / "src" / "xuanming" / "data" / "_table_descriptors.pb"

def _write_custom_tar_gz(path: Path, members: list[tuple[tarfile.TarInfo, bytes | None]]) -> None:
    with path.open("wb") as raw_fh:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw_fh, compresslevel=9, mtime=0) as gz_fh:
            with tarfile.open(fileobj=gz_fh, mode="w", format=tarfile.GNU_FORMAT) as tar:
                for info, payload in members:
                    if payload is None:
                        tar.addfile(info)
                    else:
                        info.size = len(payload)
                        tar.addfile(info, io.BytesIO(payload))


# ---------------------------------------------------------------------------
# table_sync 测试
# ---------------------------------------------------------------------------


def test_pack_verify_and_unpack_real_tables_deterministic(tmp_path: Path) -> None:
    bundle_a = tmp_path / "out_a" / "tables.tar.gz"
    bundle_b = tmp_path / "out_b" / "tables.tar.gz"

    res_a = pack_bundle(TABLES_DIR, bundle_a, descriptor_path=DESCRIPTORS_FILE)
    res_b = pack_bundle(TABLES_DIR, bundle_b, descriptor_path=DESCRIPTORS_FILE)
    # 版本号每次同步配表都会变，以随包的 manifest.json 为准，不写死。
    version = json.loads((TABLES_DIR / "manifest.json").read_text(encoding="utf-8"))["version"]

    # 两次打包必须字节级完全确定。
    assert bundle_a.read_bytes() == bundle_b.read_bytes()
    assert res_a.manifest == res_b.manifest
    assert is_lower_hex(res_a.manifest.bundle_sha256, 64)
    assert is_lower_hex(res_a.manifest.content_digest, 64)
    assert res_a.manifest.version == str(version)

    # 171 个 tables/ 文件（84 json + 84 pb + manifest / tip_text / tip_axis.json）+ 1 个 _table_descriptors.pb = 172。
    manifest_paths = {entry.path for entry in res_a.manifest.files}
    assert len(manifest_paths) == 172
    assert DESCRIPTOR_FILENAME in manifest_paths
    assert "manifest.json" in manifest_paths
    assert "item.json" in manifest_paths
    assert "item.pb" in manifest_paths

    # 校验侧车 .sha256 与 .manifest.json。
    assert res_a.sha256_path.read_text(encoding="utf-8") == (
        f"{res_a.manifest.bundle_sha256}  {bundle_a.name}\n"
    )
    sidecar_manifest = json.loads(res_a.manifest_path.read_text(encoding="utf-8"))
    assert sidecar_manifest["version"] == str(version)
    assert sidecar_manifest["bundle_sha256"] == res_a.manifest.bundle_sha256
    assert len(sidecar_manifest["files"]) == 172

    # 只读校验通过。
    verified = verify_bundle(bundle_a, expected_sha256=res_a.manifest.bundle_sha256)
    assert verified == res_a.manifest

    # 原子解包到临时目录并验证全部文件内容一致，且可被 ConfigTables 正常加载。
    dest_dir = tmp_path / "unpacked"
    unpacked_manifest = verify_and_unpack(
        bundle_a, dest_dir, expected_sha256=res_a.manifest.bundle_sha256
    )
    assert unpacked_manifest == res_a.manifest
    assert (dest_dir / "item.json").read_bytes() == (TABLES_DIR / "item.json").read_bytes()
    assert (dest_dir / DESCRIPTOR_FILENAME).read_bytes() == DESCRIPTORS_FILE.read_bytes()

    loaded_tables = ConfigTables(dest_dir, fmt="pb", descriptor_set=dest_dir / DESCRIPTOR_FILENAME)
    assert loaded_tables.version == version
    assert len(loaded_tables.tables) == 84


def test_unpack_rejects_tampered_bundle_and_preserves_existing_dest(tmp_path: Path) -> None:
    bundle_path = tmp_path / "tables.tar.gz"
    res = pack_bundle(TABLES_DIR, bundle_path)
    dest_dir = tmp_path / "live_tables"
    verify_and_unpack(bundle_path, dest_dir, expected_sha256=res.manifest.bundle_sha256)
    sentinel_file = dest_dir / "item.json"
    original_bytes = sentinel_file.read_bytes()

    # 1. 外部期望 sha256 不匹配 -> 拒绝且不破坏既有目标目录。
    wrong_sha = "0" * 64
    with pytest.raises(TableSyncError, match="archive sha256 mismatch"):
        verify_and_unpack(bundle_path, dest_dir, expected_sha256=wrong_sha)
    assert sentinel_file.read_bytes() == original_bytes
    assert not any(p.name.startswith(".extract-") for p in tmp_path.iterdir())

    # 2. 篡改归档内单个文件字节（即使不传 expected_sha256）-> 内置清单逐文件校验拦截。
    tampered_archive = tmp_path / "tampered_inner.tar.gz"
    raw_members: list[tuple[tarfile.TarInfo, bytes | None]] = []
    with tarfile.open(bundle_path, mode="r:gz") as tar:
        for member in tar:
            data = tar.extractfile(member).read()
            if member.name == "item.json":
                data = data + b" "
            info = tarfile.TarInfo(name=member.name)
            info.mode = 0o644
            info.mtime = 0
            raw_members.append((info, data))
    _write_custom_tar_gz(tampered_archive, raw_members)

    with pytest.raises(TableSyncError, match="size mismatch|sha256 mismatch"):
        verify_and_unpack(tampered_archive, dest_dir)
    assert sentinel_file.read_bytes() == original_bytes


@pytest.mark.parametrize(
    ("evil_name", "member_type", "error_pattern"),
    [
        ("../evil.json", tarfile.REGTYPE, "forbidden path or traversal"),
        ("sub/../../evil.json", tarfile.REGTYPE, "forbidden path or traversal"),
        ("/etc/passwd", tarfile.REGTYPE, "forbidden path or traversal"),
        ("..\\evil.json", tarfile.REGTYPE, "forbidden path or traversal"),
        ("C:evil.json", tarfile.REGTYPE, "forbidden path or traversal"),
        ("link.json", tarfile.SYMTYPE, "forbidden type"),
        ("hardlink.json", tarfile.LNKTYPE, "forbidden type"),
    ],
)
def test_unpack_rejects_path_traversal_and_symlinks(
    tmp_path: Path,
    evil_name: str,
    member_type: bytes,
    error_pattern: str,
) -> None:
    malicious = tmp_path / "evil.tar.gz"
    info = tarfile.TarInfo(name=evil_name)
    info.type = member_type
    info.mode = 0o644
    if member_type in (tarfile.SYMTYPE, tarfile.LNKTYPE):
        info.linkname = "target.json"
        members = [(info, None)]
    else:
        members = [(info, b'{"pwned": true}')]

    # 同时附带一个最小清单，确保报错来自路径/类型守卫而非缺清单。
    manifest_info = tarfile.TarInfo(name=BUNDLE_MANIFEST_FILENAME)
    manifest_info.mode = 0o644
    members.append((manifest_info, b'{"version":"1","files":[]}'))
    _write_custom_tar_gz(malicious, members)

    dest_dir = tmp_path / "safe_dest"
    with pytest.raises(TableSyncError, match=error_pattern):
        verify_and_unpack(malicious, dest_dir)

    assert not dest_dir.exists()
    assert not (tmp_path / "evil.json").exists()
    assert not any(p.name.startswith(".extract-") for p in tmp_path.iterdir())


def test_pointer_read_write_round_trip_and_validation(tmp_path: Path) -> None:
    pointer_file = tmp_path / POINTER_FILENAME
    digest_a = hashlib.sha256(b"bundle-v34").hexdigest()
    digest_b = hashlib.sha256(b"bundle-v35").hexdigest()

    ptr_v1 = TablePointer(
        current_version="34",
        bundle_key=object_key("0123456789abcdef", digest_a),
        bundle_sha256=digest_a,
        updated_ms=1763950000123,
    )
    assert object_sha256_key("0123456789abcdef", digest_a) == f"{ptr_v1.bundle_key}.sha256"

    write_pointer(pointer_file, ptr_v1)
    assert read_pointer(pointer_file) == ptr_v1

    # 覆盖写保持原子且更新全部字段。
    ptr_v2 = TablePointer(
        current_version="35",
        bundle_key=object_key("0123456789abcdef", digest_b),
        bundle_sha256=digest_b,
        updated_ms=1763950005999,
    )
    write_pointer(pointer_file, ptr_v2)
    assert read_pointer(pointer_file) == ptr_v2

    # 校验异常指针与损坏文件（fail-closed）。
    with pytest.raises(TableSyncError, match="64 lower-hex"):
        TablePointer(
            current_version="35",
            bundle_key="tables/a/b.tar.gz",
            bundle_sha256="NOT_HEX",
            updated_ms=1,
        )
    with pytest.raises(TableSyncError, match="non-negative integer"):
        TablePointer(
            current_version="35",
            bundle_key="tables/a/b.tar.gz",
            bundle_sha256=digest_b,
            updated_ms=-1,
        )

    bad_pointer = tmp_path / "bad_pointer.json"
    bad_pointer.write_text("{broken json", encoding="utf-8")
    with pytest.raises(TableSyncError, match="failed to parse pointer"):
        read_pointer(bad_pointer)

    with pytest.raises(TableSyncError, match="pointer file not found"):
        read_pointer(tmp_path / "missing_pointer.json")
