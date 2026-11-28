from importlib.resources import files
from dataclasses import replace
import hashlib
from types import SimpleNamespace

import pytest

from xuanming.data import ConfigTables
from xuanming.data.navigation import AuthoredNavBounds, NavigationMesh, load_navigation


def test_original_maps_snap_spawns_and_share_identical_config_paths():
    tables = ConfigTables()
    meshes = load_navigation(tables)
    rows = [row for row in tables["BaseScene"].rows() if row.nav_bin_file]
    assert set(meshes) == {row.id for row in rows} == set(range(1, 22)) | {18000, 20000}
    assert meshes[1] is meshes[16] and meshes[17] is meshes[19]
    assert meshes[1] is not meshes[2]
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


def test_yuexi_bay_routes_and_mask_geometry():
    mesh = load_navigation(ConfigTables())[3]
    spawn = (163.25, 89.75, 0.0)
    for dock in ((197.5, 263.75, 0.0), (97.25, 214.0, 0.0)):
        path = mesh.find_path(spawn, dock)
        assert path and path[0] == spawn and path[-1] == dock
        assert all(mesh.validate_move(a, b)[0] for a, b in zip(path, path[1:]))
    assert mesh.snap((spawn[0], 337.5, 0.0)) is None

    mask = mesh.mask
    bitmap = bytearray(mask.packed)
    bitmap[0] ^= 0x80
    mesh.mask = replace(mask, packed=bytes(bitmap))
    with pytest.raises(ValueError, match="does not match"):
        mesh.verify_mask_geometry()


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


def test_approach_path_resolves_blocked_and_out_of_bounds_on_mask_and_mesh():
    # 1. 带严格位图的月汐湾：点击阻挡/越界点，严格 find_path 拒绝，find_approach_path 走到最近合法岸边且每段可走。
    yuexi = load_navigation(ConfigTables())[3]
    spawn = (163.25, 89.75, 0.0)
    far_outside = (163.25, 400.0, 0.0)
    assert yuexi.find_path(spawn, far_outside) is None
    approach = yuexi.find_approach_path(spawn, far_outside)
    assert approach is not None and len(approach) >= 2
    assert yuexi.snap(approach[-1]) is not None
    assert all(yuexi.validate_move(a, b)[0] for a, b in zip(approach, approach[1:]))
    assert yuexi.find_approach_path(approach[-1], far_outside) == (approach[-1],)
    assert yuexi.find_approach_path(spawn, (float("nan"), 0.0, 0.0)) is None

    # 2. 纯 Detour 网格：点击墙内/远处障碍，走到起点连通域最近合法点且每段通过 validate_move。
    main = NavigationMesh.from_bytes(files("xuanming.data").joinpath("nav", "main_scene.bin").read_bytes())
    start = (133.0, 199.0, 0.0)
    blocked = (200.0, 199.0, 0.0)
    assert main.find_path(start, blocked) is None
    mesh_approach = main.find_approach_path(start, blocked)
    assert mesh_approach is not None and len(mesh_approach) >= 2
    assert main.snap(mesh_approach[-1]) is not None
    assert all(main.validate_move(a, b)[0] for a, b in zip(mesh_approach, mesh_approach[1:]))


def test_summit_snow_18000_routes_and_blocks_obstacles():
    mesh = load_navigation(ConfigTables())[18000]
    spawn = (249.84375, 148.4375, 0.0)
    assert mesh.snap(spawn) == spawn
    for target in (
        (352.96875, 9.375, 0.0),     # 西北浮空石阶顶
        (335.0, 153.125, 0.0),       # 山顶雪祠东前院
        (35.78125, 197.65625, 0.0),  # 下层双石像南侧
        (61.5625, 254.6875, 0.0),    # 下层双石像东侧
    ):
        path = mesh.find_path(spawn, target)
        assert path and path[0] == spawn and path[-1] == target
        assert all(mesh.validate_move(a, b)[0] for a, b in zip(path, path[1:]))
    for blocked in (
        (268.59375, 182.8125, 0.0),  # 中秋圆台玉兔月饼案台
        (58.4375, 203.125, 0.0),     # 双石像雪池水面
        (184.21875, 300.78125, 0.0), # 右侧填充边
        (3.359375, 140.625, 0.0),    # 底部填充边
    ):
        assert mesh.snap(blocked) is None
        assert mesh.find_path(spawn, blocked) is None


def test_linghe_ferry_scene_7_strict_nav_and_approach_pathfinding():
    tables = ConfigTables()
    row7 = tables["BaseScene"].get(7)
    assert row7 is not None and "linghe-ferry" in row7.nav_bin_file
    spawn = (row7.spawn_x, row7.spawn_y, row7.spawn_z)
    assert spawn[0] == pytest.approx(134.86824, abs=1e-4)
    assert spawn[1] == pytest.approx(56.66733, abs=1e-4)

    mesh = load_navigation(tables)[7]
    assert mesh.versioned_mask and mesh.mask is not None
    assert mesh.snap(spawn) == spawn

    walkable_far = (343.5360107421875, 219.75, 0.0)
    direct = mesh.find_path(spawn, walkable_far)
    assert direct is not None and direct[0] == spawn and direct[-1] == walkable_far
    assert all(mesh.validate_move(a, b)[0] for a, b in zip(direct, direct[1:]))

    blocked = (407.6453857421875, 0.75, 0.0)
    assert mesh.snap(blocked) is None
    assert mesh.find_path(spawn, blocked) is None
    approach_blocked = mesh.find_approach_path(spawn, blocked)
    assert approach_blocked is not None and len(approach_blocked) >= 2
    assert mesh.snap(approach_blocked[-1]) is not None
    assert all(mesh.validate_move(a, b)[0] for a, b in zip(approach_blocked, approach_blocked[1:]))

    far_outside = (spawn[0], mesh.mask.effective_x + mesh.mask.effective_width + 500.0, 0.0)
    assert mesh.find_path(spawn, far_outside) is None
    approach_outside = mesh.find_approach_path(spawn, far_outside)
    assert approach_outside is not None and len(approach_outside) >= 2
    assert mesh.snap(approach_outside[-1]) is not None
    assert all(mesh.validate_move(a, b)[0] for a, b in zip(approach_outside, approach_outside[1:]))
    assert mesh.find_approach_path(approach_outside[-1], far_outside) == (approach_outside[-1],)
