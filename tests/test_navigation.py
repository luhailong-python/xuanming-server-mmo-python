from importlib.resources import files
from dataclasses import replace
import hashlib
import json
from types import SimpleNamespace

import pytest

from xuanming.data import ConfigTables
from xuanming.data.navigation import AuthoredNavBounds, NavigationMesh, load_navigation


@pytest.fixture(scope="module")
def nav_context():
    tables = ConfigTables()
    return tables, load_navigation(tables)


def test_original_maps_snap_spawns_and_share_identical_config_paths(nav_context):
    tables, meshes = nav_context
    rows = [row for row in tables["BaseScene"].rows() if row.nav_bin_file]
    assert set(meshes) == {row.id for row in rows} == {1, 15, 17, 18, 19, 20, 21, 30, 34, 9000, 18000, 40140}
    for removed_id in (2, 3, 4, 10, 25, 7000, 8000, 8100, 19000, 20000, 23007, 50001):
        assert removed_id not in meshes and tables["BaseScene"].get(removed_id) is None and tables["World"].get(removed_id) is None
    assert meshes[1] is not meshes[34] and meshes[17] is meshes[19] and meshes[17] is not meshes[20]
    for row in rows:
        spawn = row.spawn_x, row.spawn_y, row.spawn_z
        assert meshes[row.id].snap(spawn) == spawn


def test_original_main_mesh_blocks_wall_and_routes_around_it():
    main = NavigationMesh.from_bytes(files("xuanming.data").joinpath("nav", "main_scene.bin").read_bytes())
    start = (133.0, 199.0, 0.0)
    assert main.snap((133.0, 199.0, 2.0)) == start
    assert main.snap((133.0, 199.0, 4.0)) is None
    assert main.validate_move((0.0, 0.0, 0.0), start) == (False, None)

    # This segment crosses the native tile seam x=154.01 at ground level.
    assert main.validate_move(start, (160.0, 199.0, 1.0)) == (True, (160.0, 199.0, 0.0))
    allowed, position = main.validate_move(start, (200.0, 199.0, 0.0))
    assert not allowed and position == pytest.approx((177.96, 199.0, 0.0))

    target = (95.0, 80.0, 0.0)
    assert not main.validate_move(start, target)[0]
    path = main.find_path(start, target)
    assert path[0] == start and path[-1] == target and len(path) > 2
    assert all(main.validate_move(a, b) == (True, b) for a, b in zip(path, path[1:]))
    assert main.find_path(start, (200.0, 199.0, 0.0)) is None


def test_mset_loader_rejects_truncation_and_unsupported_tile_layout():
    valid = files("xuanming.data").joinpath("nav", "main_scene.bin").read_bytes()
    with pytest.raises(ValueError, match="tile range"):
        NavigationMesh.from_bytes(valid[:-1])
    layered = bytearray(valid)
    layered[114] = 1  # MSET header + first tile header + Detour version.
    with pytest.raises(ValueError, match="flat ground"):
        NavigationMesh.from_bytes(layered)


def test_mask_must_match_mesh_geometry(nav_context):
    _, meshes = nav_context
    mesh = meshes[30]
    mask = mesh.mask
    bitmap = bytearray(mask.packed)
    bitmap[0] ^= 0x80
    mesh.mask = replace(mask, packed=bytes(bitmap))
    try:
        with pytest.raises(ValueError, match="does not match"):
            mesh.verify_mask_geometry()
    finally:
        mesh.mask = mask


def test_authored_navigation_contract_load_and_limits(tmp_path, monkeypatch):
    from xuanming.data import navigation

    root = tmp_path / "nav" / "authored_maps" / "sample"
    root.mkdir(parents=True)
    mesh_data = files("xuanming.data").joinpath("nav", "main_scene.bin").read_bytes()
    bounds_data = b"ANAV 1\n0 0 300 300 0\n"
    (root / "scene.bin").write_bytes(mesh_data)
    (root / "scene.bin.authored").write_bytes(bounds_data)
    (root / "scene.bin.sha256").write_text(
        hashlib.sha256(mesh_data).hexdigest() + "\n" + hashlib.sha256(bounds_data).hexdigest() + "\n"
    )
    monkeypatch.setattr(navigation, "files", lambda name: tmp_path)
    row = SimpleNamespace(id=1, nav_bin_file="data/scene_nav_bin/authored_maps/sample/scene.bin",
                          spawn_x=133., spawn_y=199., spawn_z=0.)
    tables = {"BaseScene": SimpleNamespace(rows=lambda: [row])}
    mesh = load_navigation(tables)[1]
    spawn = (133., 199., 0.)
    assert mesh.snap(spawn) == spawn
    assert mesh.snap((133., 300., 0.)) is None
    assert mesh.validate_move(spawn, (133., 300., 0.)) == (False, spawn)
    assert mesh.snap((133., 199., 0.1)) is None
    assert mesh.find_path(spawn, (133., 300., 0.)) is None

    (root / "scene.bin.mask").write_bytes(b"old mask")
    assert not load_navigation(tables)
    (root / "scene.bin.mask").unlink()
    (root / "scene.bin.authored").write_bytes(b"ANAV 1\n0 0 300 300 1\n")
    assert not load_navigation(tables)

    for invalid in (b"ANAV 1\n0 0 0 300 0\n", b"ANAV 1\n0 0 300 300 1\n"):
        with pytest.raises(ValueError):
            AuthoredNavBounds.from_bytes(invalid)


def test_approach_path_resolves_blocked_and_out_of_bounds_on_mask_and_mesh(nav_context):
    # 1. 带严格位图的地图（30）：点击阻挡/越界点，严格 find_path 拒绝，find_approach_path 走到最近合法岸边且每段可走。
    _, meshes = nav_context
    strict = meshes[30]
    spawn = (52.0, 116.0, 0.0)
    far_outside = (52.0, 600.0, 0.0)
    assert strict.find_path(spawn, far_outside) is None
    approach = strict.find_approach_path(spawn, far_outside)
    assert approach is not None and len(approach) >= 2
    assert strict.snap(approach[-1]) is not None
    assert all(strict.validate_move(a, b)[0] for a, b in zip(approach, approach[1:]))
    assert strict.find_approach_path(approach[-1], far_outside) == (approach[-1],)
    assert strict.find_approach_path(spawn, (float("nan"), 0.0, 0.0)) is None

    # 2. 纯 Detour 网格：点击墙内/远处障碍，走到起点连通域最近合法点且每段通过 validate_move。
    main = NavigationMesh.from_bytes(files("xuanming.data").joinpath("nav", "main_scene.bin").read_bytes())
    start = (133.0, 199.0, 0.0)
    blocked = (200.0, 199.0, 0.0)
    assert main.find_path(start, blocked) is None
    mesh_approach = main.find_approach_path(start, blocked)
    assert mesh_approach is not None and len(mesh_approach) >= 2
    assert main.snap(mesh_approach[-1]) is not None
    assert all(main.validate_move(a, b)[0] for a, b in zip(mesh_approach, mesh_approach[1:]))


# 可走的目标点取地图包自带的地标（随导航一起同步）；阻挡点与 C++ festival_navigation_test.cpp 同值，山顶雪区那张 C++ 没列，取右侧填充边。
@pytest.mark.parametrize("scene_id,blocked", [
    (1, (99.0, 252.0, 0.0)),
    (15, (64.25, 232.25, 0.0)),
    (30, (88.75, 73.25, 0.0)),
    (34, (127.125, 200.0, 0.0)),
    (9000, (272.0, 83.0, 0.0)),
    (18000, (184.21875, 300.78125, 0.0)),
    (40140, (46.0, 92.0, 0.0)),
])
def test_current_map_reaches_every_landmark_and_keeps_blocked_points(nav_context, scene_id, blocked):
    tables, meshes = nav_context
    row, mesh = tables["BaseScene"].get(scene_id), meshes[scene_id]
    spawn = (row.spawn_x, row.spawn_y, row.spawn_z)
    assert mesh.versioned_mask and mesh.mask is not None and mesh.snap(spawn) == spawn

    package = files("xuanming.data").joinpath("nav", *row.nav_bin_file.split("/")[2:-1], "navigation.json")
    stats = json.loads(package.read_text("utf-8"))["stats"]
    for name, mark in stats["landmarks"].items():
        target = (mark["world"]["z"], mark["world"]["x"], 0.0)  # 客户端 (x, z) → 服务端 (z, x)
        path = mesh.find_path(spawn, target)
        assert path and path[0] == spawn and path[-1] == pytest.approx(target), name
        assert all(mesh.validate_move(a, b)[0] for a, b in zip(path, path[1:])), name

    marks = stats.get("blockedLandmarks") or stats.get("blockedProbes")
    points = [blocked]
    if isinstance(marks, dict):
        points += [(mark["world"]["z"], mark["world"]["x"], 0.0) for mark in marks.values()]
    for point in points:
        assert mesh.snap(point) is None and mesh.find_path(spawn, point) is None, point

    approach = mesh.find_approach_path(spawn, blocked)
    assert approach is not None and len(approach) >= 2 and mesh.snap(approach[-1]) is not None
    assert all(mesh.validate_move(a, b)[0] for a, b in zip(approach, approach[1:]))
