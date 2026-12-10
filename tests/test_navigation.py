from importlib.resources import files
from dataclasses import replace
import hashlib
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
    assert set(meshes) == {row.id for row in rows} == set(range(1, 36)) | {1000, 1007, 2000, 3000, 4000, 6000, 7000, 7001, 8000, 8001, 8100, 8200, 9000, 10100, 11000, 11005, 15000, 18000, 19000, 19002, 20000, 23000, 23007, 24000, 33009, 40140, 41081, 50001, 60000}
    assert 19003 not in meshes and tables["BaseScene"].get(19003) is None and tables["World"].get(19003) is None
    assert meshes[1] is not meshes[5] and meshes[17] is meshes[19]
    assert meshes[1] is not meshes[2] and meshes[1] is not meshes[16]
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


def test_yuexi_bay_routes_and_mask_geometry(nav_context):
    _, meshes = nav_context
    mesh = meshes[3]
    spawn = (152.0, 67.0, 0.0)
    for dock in ((169.75, 181.25, 0.0), (99.125, 148.4375, 0.0)):
        path = mesh.find_path(spawn, dock)
        assert path and path[0] == spawn and path[-1] == dock
        assert all(mesh.validate_move(a, b)[0] for a, b in zip(path, path[1:]))
    assert mesh.snap((138.8125, 226.5625, 0.0)) is None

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
    # 1. 带严格位图的月汐湾：点击阻挡/越界点，严格 find_path 拒绝，find_approach_path 走到最近合法岸边且每段可走。
    _, meshes = nav_context
    yuexi = meshes[3]
    spawn = (152.0, 67.0, 0.0)
    far_outside = (152.0, 400.0, 0.0)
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


def test_summit_snow_18000_routes_and_blocks_obstacles(nav_context):
    _, meshes = nav_context
    mesh = meshes[18000]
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


def test_linghe_ferry_scene_7_strict_nav_and_approach_pathfinding(nav_context):
    tables, meshes = nav_context
    row7 = tables["BaseScene"].get(7)
    assert row7 is not None and "linghe-ferry" in row7.nav_bin_file
    spawn = (row7.spawn_x, row7.spawn_y, row7.spawn_z)
    assert spawn[0] == pytest.approx(134.86824, abs=1e-4)
    assert spawn[1] == pytest.approx(56.66733, abs=1e-4)

    mesh = meshes[7]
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


def test_yunxiao_palace_scene_8_strict_nav_and_approach_pathfinding(nav_context):
    tables, meshes = nav_context
    row8 = tables["BaseScene"].get(8)
    assert row8 is not None and "yunxiao-palace/yunxiao-palace-20261128-v001/scene.bin" in row8.nav_bin_file
    spawn = (row8.spawn_x, row8.spawn_y, row8.spawn_z)
    assert spawn == (73.0, 80.0, 0.0)

    mesh = meshes[8]
    assert mesh.versioned_mask and mesh.mask is not None
    assert mesh.snap(spawn) == spawn

    for target in (
        (24.0, 33.25, 0.0),    # 西南山门门洞
        (93.5, 57.5, 0.0),     # 演武堂院中
        (149.75, 51.0, 0.0),   # 莲花池石桥中段
        (152.25, 96.0, 0.0),   # 上层悬崖主桥中段
        (151.0, 159.0, 0.0),   # 凌霄主殿广场东侧
        (77.75, 108.0, 0.0),   # 下层悬崖石桥中段
        (54.0, 145.0, 0.0),    # 工坊庭院中央
    ):
        path = mesh.find_path(spawn, target)
        assert path is not None and path[0] == spawn and path[-1] == target
        assert all(mesh.validate_move(a, b)[0] for a, b in zip(path, path[1:]))

    for blocked in (
        (94.5, 42.0, 0.0),     # 演武堂战鼓
        (150.0, 62.0, 0.0),    # 莲花池东侧水面
        (104.5, 100.0, 0.0),   # 中央悬崖沟壑
        (153.0, 147.5, 0.0),   # 主殿中轴香炉
        (113.0, 168.5, 0.0),   # 钟亭古钟
        (58.5, 222.5, 0.0),    # 旧碧渊占位出生点（越界）
    ):
        assert mesh.snap(blocked) is None
        assert mesh.find_path(spawn, blocked) is None

    approach_chasm = mesh.find_approach_path(spawn, (104.5, 100.0, 0.0))
    assert approach_chasm is not None and len(approach_chasm) >= 2
    assert mesh.snap(approach_chasm[-1]) is not None
    assert all(mesh.validate_move(a, b)[0] for a, b in zip(approach_chasm, approach_chasm[1:]))


def test_xuanyuan_tomb_f1_scene_10_strict_nav_and_approach_pathfinding(nav_context):
    tables, meshes = nav_context
    row10 = tables["BaseScene"].get(10)
    assert row10 is not None and "xuanyuan-tomb-f1/xuanyuan-tomb-f1-hd4x-20261202-v001/scene.bin" in row10.nav_bin_file
    spawn = (row10.spawn_x, row10.spawn_y, row10.spawn_z)
    assert spawn == (55.0, 90.0, 0.0)

    mesh = meshes[10]
    assert mesh.versioned_mask and mesh.mask is not None
    assert mesh.snap(spawn) == spawn

    for target in (
        (101.25, 71.6796875, 0.0),   # 北侧供台门廊
        (71.953125, 51.5625, 0.0),   # 左石阶
        (76.0546875, 130.859375, 0.0), # 右石阶
        (37.578125, 56.640625, 0.0), # 西南长沟外廊
        (32.890625, 143.75, 0.0),    # 东南洞口
    ):
        path = mesh.find_path(spawn, target)
        assert path is not None and path[0] == spawn and path[-1] == target
        assert all(mesh.validate_move(a, b)[0] for a, b in zip(path, path[1:]))

    for blocked in (
        (91.484375, 51.5625, 0.0),   # 双节供台
        (67.65625, 96.875, 0.0),     # 中央巨骨
        (45.78125, 150.0, 0.0),      # 东南双节道具
        (61.40625, 183.59375, 0.0),  # 右侧补边
        (4.375, 78.125, 0.0),        # 底部补边
    ):
        assert mesh.snap(blocked) is None
        assert mesh.find_path(spawn, blocked) is None

    approach = mesh.find_approach_path(spawn, (67.65625, 96.875, 0.0))
    assert approach is not None and len(approach) >= 2
    assert mesh.snap(approach[-1]) is not None
    assert all(mesh.validate_move(a, b)[0] for a, b in zip(approach, approach[1:]))


def test_map19002_scene_19002_strict_nav_and_approach_pathfinding(nav_context):
    tables, meshes = nav_context
    row = tables["BaseScene"].get(19002)
    assert row is not None and "map19002/pc19002-hd8-20261128/scene.bin" in row.nav_bin_file
    spawn = (row.spawn_x, row.spawn_y, row.spawn_z)
    assert spawn == (117.5, 177.5, 0.0)

    mesh = meshes[19002]
    assert mesh.versioned_mask and mesh.mask is not None
    assert mesh.snap(spawn) == spawn

    for target in (
        (150.0, 175.78125, 0.0),      # 望星阁圆台
        (116.015625, 129.6875, 0.0),  # 中央石拱桥
        (176.171875, 75.78125, 0.0),  # 西北山门上院
        (95.3125, 46.09375, 0.0),     # 月洞门
        (61.71875, 60.15625, 0.0),    # 西南木桥
        (21.875, 134.375, 0.0),       # 南主入口大道
        (67.96875, 209.375, 0.0),     # 东南作坊院
    ):
        path = mesh.find_path(spawn, target)
        assert path is not None and path[0] == spawn and path[-1] == target
        assert all(mesh.validate_move(a, b)[0] for a, b in zip(path, path[1:]))

    for blocked in (
        (170.3125, 210.9375, 0.0),    # 望星阁本体
        (78.90625, 117.1875, 0.0),    # 莲池水面
        (57.8125, 232.421875, 0.0),   # 作坊水井
        (106.25, 273.4375, 0.0),      # 右侧补边
        (5.46875, 132.8125, 0.0),     # 底部补边
    ):
        assert mesh.snap(blocked) is None
        assert mesh.find_path(spawn, blocked) is None

    approach = mesh.find_approach_path(spawn, (78.90625, 117.1875, 0.0))
    assert approach is not None and len(approach) >= 2
    assert mesh.snap(approach[-1]) is not None
    assert all(mesh.validate_move(a, b)[0] for a, b in zip(approach, approach[1:]))


def test_guideng_market_scene_9_strict_nav_and_approach_pathfinding(nav_context):
    tables, meshes = nav_context
    row9 = tables["BaseScene"].get(9)
    assert row9 is not None and "guideng-market/guideng-market-20261128-v001/scene.bin" in row9.nav_bin_file
    spawn = (row9.spawn_x, row9.spawn_y, row9.spawn_z)
    assert spawn == (62.96875, 85.15625, 0.0)

    mesh = meshes[9]
    assert mesh.versioned_mask and mesh.mask is not None
    assert mesh.snap(spawn) == spawn

    for target in (
        (24.8828125, 10.3515625, 0.0),  # 西南石桥中段
        (54.9609375, 57.03125, 0.0),    # 绸缎庄门前
        (98.90625, 84.765625, 0.0),     # 北石巷民居院
        (73.7109375, 115.625, 0.0),     # 东侧茶馆前
        (102.03125, 150.0, 0.0),        # 东北牌坊官道
        (18.828125, 71.09375, 0.0),     # 陶铺前南街
        (32.890625, 127.34375, 0.0),    # 东南糕点铺南街
    ):
        path = mesh.find_path(spawn, target)
        assert path is not None and path[0] == spawn and path[-1] == target
        assert all(mesh.validate_move(a, b)[0] for a, b in zip(path, path[1:]))

    for blocked in (
        (41.484375, 111.71875, 0.0),    # 广场中心大树
        (86.40625, 111.71875, 0.0),     # 茶馆建筑主体
        (46.5625, 125.0, 0.0),          # 东侧双节装修改动区
        (26.25, 17.96875, 0.0),         # 西南石桥护栏
        (6.71875, 80.0, 0.0),           # 底部填充边
    ):
        assert mesh.snap(blocked) is None
        assert mesh.find_path(spawn, blocked) is None

    approach = mesh.find_approach_path(spawn, (41.484375, 111.71875, 0.0))
    assert approach is not None and len(approach) >= 2
    assert mesh.snap(approach[-1]) is not None
    assert all(mesh.validate_move(a, b)[0] for a, b in zip(approach, approach[1:]))


def test_map08100_scene_8100_strict_nav_and_approach_pathfinding(nav_context):
    tables, meshes = nav_context
    row = tables["BaseScene"].get(8100)
    assert row is not None and "map08100/pc08100-hd4x-20261202/scene.bin" in row.nav_bin_file
    spawn = (row.spawn_x, row.spawn_y, row.spawn_z)
    assert spawn == (47.5, 102.5, 0.0)

    mesh = meshes[8100]
    assert mesh.versioned_mask and mesh.mask is not None
    assert mesh.snap(spawn) == spawn

    for target in (
        (98.125, 85.0, 0.0),    # 北洞口门廊
        (85.625, 65.0, 0.0),    # 北殿西翼
        (87.5, 120.0, 0.0),     # 东北供台前
        (67.5, 65.0, 0.0),      # 左侧宽石阶中段
        (72.5, 145.0, 0.0),     # 右侧石阶中段
        (52.5, 35.0, 0.0),      # 西侧弯道
        (33.125, 72.5, 0.0),    # 西南外道中段
        (20.0, 110.0, 0.0),     # 南侧路口
        (32.5, 145.0, 0.0),     # 东南大厅中央
        (33.75, 170.0, 0.0),    # 东南洞口前
    ):
        path = mesh.find_path(spawn, target)
        assert path is not None and path[0] == spawn and path[-1] == target
        assert all(mesh.validate_move(a, b)[0] for a, b in zip(path, path[1:]))

    for blocked in (
        (93.125, 78.75, 0.0),   # 左石台
        (95.0, 118.75, 0.0),    # 春节聚宝盆供台
        (96.25, 116.25, 0.0),   # 中秋大玉兔供台
        (63.125, 110.0, 0.0),   # 中央石雕碎石
        (61.875, 37.5, 0.0),    # 西侧小方坑
        (42.5, 80.0, 0.0),      # 左下长沟
        (45.0, 135.0, 0.0),     # 右下长沟
        (30.625, 172.5, 0.0),   # 东南洞口灯笼
        (60.0, 7.5, 0.0),       # 左侧留边
        (60.0, 192.5, 0.0),     # 右侧留边
        (118.125, 100.0, 0.0),  # 顶部留边
        (1.875, 100.0, 0.0),    # 底部留边
    ):
        assert mesh.snap(blocked) is None
        assert mesh.find_path(spawn, blocked) is None

    approach = mesh.find_approach_path(spawn, (42.5, 80.0, 0.0))
    assert approach is not None and len(approach) >= 2
    assert mesh.snap(approach[-1]) is not None
    assert all(mesh.validate_move(a, b)[0] for a, b in zip(approach, approach[1:]))


def test_map10100_scene_10100_strict_nav_and_approach_pathfinding(nav_context):
    tables, meshes = nav_context
    row = tables["BaseScene"].get(10100)
    assert row is not None and "map10100/pc10100-hd8-20261128/scene.bin" in row.nav_bin_file
    spawn = (row.spawn_x, row.spawn_y, row.spawn_z)
    assert spawn == (83.75, 113.75, 0.0)

    mesh = meshes[10100]
    assert mesh.versioned_mask and mesh.mask is not None
    assert mesh.snap(spawn) == spawn

    for target in (
        (36.25, 34.25, 0.0),    # 左下阶梯北侧平台
        (30.25, 33.25, 0.0),    # 左下阶梯南侧平台
        (52.25, 7.25, 0.0),     # 西端外弯
        (45.25, 43.25, 0.0),    # 西南鞭炮下方通道
        (64.25, 56.25, 0.0),    # 西侧主岔口
        (106.25, 97.75, 0.0),   # 北端山顶主弯
        (69.25, 146.75, 0.0),   # 东侧折返北端
        (58.75, 148.75, 0.0),   # 东侧折返弯头
        (26.75, 82.25, 0.0),    # 南端底部大弯
        (80.25, 175.25, 0.0),   # 东端石门洞口内廊
    ):
        path = mesh.find_path(spawn, target)
        assert path is not None and path[0] == spawn and path[-1] == target
        assert all(mesh.validate_move(a, b)[0] for a, b in zip(path, path[1:]))

    for blocked in (
        (33.25, 34.25, 0.0),    # 左下下沉阶梯坑口
        (64.25, 44.25, 0.0),    # 西深谷尖峰顶
        (83.75, 80.25, 0.0),    # 中央大裂谷
        (38.75, 78.25, 0.0),    # 南侧长沟裂谷
        (32.75, 46.25, 0.0),    # 阶梯右春节鞭炮/福垫
        (47.25, 42.75, 0.0),    # 西南春节鞭炮/福垫
        (68.75, 44.25, 0.0),    # 西石龛下春节鞭炮/福垫
        (80.25, 96.25, 0.0),    # 太极台西南春节鞭炮/福垫
        (50.75, 116.75, 0.0),   # 东南弯春节鞭炮/福垫
        (82.75, 171.25, 0.0),   # 东石门左柱灯笼
        (80.25, 179.75, 0.0),   # 东石门右柱灯笼
        (74.75, 191.25, 0.0),   # 右侧透明补边
        (7.75, 90.25, 0.0),     # 底部透明补边
    ):
        assert mesh.snap(blocked) is None
        assert mesh.find_path(spawn, blocked) is None

    approach = mesh.find_approach_path(spawn, (83.75, 80.25, 0.0))
    assert approach is not None and len(approach) >= 2
    assert mesh.snap(approach[-1]) is not None
    assert all(mesh.validate_move(a, b)[0] for a, b in zip(approach, approach[1:]))


@pytest.mark.parametrize(
    "scene_id,nav_fragment,expected_spawn,walk_targets,blocked_points,approach_target",
    [
        (
            11,
            "xuanyuan-tomb-f2/xuanyuan-tomb-f2-hd4x-20261202-v002/scene.bin",
            (77.75, 93.75, 0.0),
            [(95.75, 96.25, 0.0), (54.25, 75.25, 0.0), (23.75, 73.25, 0.0), (56.75, 154.25, 0.0)],
            [(102.75, 96.25, 0.0), (68.25, 96.25, 0.0), (34.75, 70.25, 0.0), (61.25, 187.75, 0.0)],
            (68.25, 96.25, 0.0),
        ),
        (
            12,
            "hefeng-water-pavilion/hefeng-water-pavilion-20261128-v002/scene.bin",
            (70.25, 80.25, 0.0),
            [(197.75, 131.25, 0.0), (157.75, 66.25, 0.0), (123.75, 74.25, 0.0), (53.75, 133.75, 0.0), (70.25, 227.25, 0.0)],
            [(175.75, 33.75, 0.0), (117.75, 36.75, 0.0), (114.25, 179.75, 0.0), (102.25, 237.75, 0.0)],
            (114.25, 179.75, 0.0),
        ),
        (
            13,
            "xuanchao-marsh/xuanchao-marsh-20261128-v001/scene.bin",
            (174.5, 199.5, 0.0),
            [(9.5, 20.5, 0.0), (127.5, 86.5, 0.0), (154.5, 172.5, 0.0), (184.5, 235.5, 0.0), (261.5, 186.5, 0.0)],
            [(264.5, 64.5, 0.0), (238.5, 162.5, 0.0), (127.5, 108.5, 0.0), (94.5, 227.5, 0.0)],
            (182.5, 102.5, 0.0),
        ),
        (
            14,
            "tingzhu-village/tingzhu-village-20261128-v001/scene.bin",
            (49.147705078125, 78.75, 0.0),
            [(5.147705078125, 77.25, 0.0), (109.147705078125, 75.75, 0.0), (114.647705078125, 127.75, 0.0), (39.647705078125, 141.25, 0.0)],
            [(129.147705078125, 78.75, 0.0), (82.647705078125, 124.25, 0.0), (100.647705078125, 132.25, 0.0), (72.147705078125, 154.25, 0.0)],
            (100.647705078125, 132.25, 0.0),
        ),
        (
            15,
            "yunyin-estate/yunyin-estate-20261128-v001/scene.bin",
            (65.25, 125.25, 0.0),
            [(18.25, 64.25, 0.0), (76.75, 53.25, 0.0), (89.25, 69.75, 0.0), (91.25, 156.25, 0.0), (50.25, 180.25, 0.0), (82.25, 196.25, 0.0)],
            [(58.25, 54.25, 0.0), (82.25, 53.25, 0.0), (96.25, 68.25, 0.0), (92.25, 184.25, 0.0), (64.25, 232.25, 0.0), (2.25, 120.25, 0.0)],
            (58.25, 54.25, 0.0),
        ),
        (
            8000,
            "map08000/pc08000-taiji-hd4x-20261202/scene.bin",
            (82.75, 134.25, 0.0),
            [(28.25, 96.25, 0.0), (52.25, 52.25, 0.0), (62.25, 166.25, 0.0), (115.25, 176.25, 0.0), (96.25, 33.25, 0.0), (133.25, 70.75, 0.0)],
            [(55.25, 32.25, 0.0), (95.25, 132.25, 0.0), (123.25, 167.25, 0.0), (28.25, 159.25, 0.0), (64.25, 112.25, 0.0), (139.25, 70.25, 0.0)],
            (64.25, 112.25, 0.0),
        ),
        (
            19000,
            "map19000/pc19000-hd4x-20261202-v001/scene.bin",
            (87.75, 75.25, 0.0),
            [(117.75, 46.25, 0.0), (84.75, 32.25, 0.0), (96.75, 126.75, 0.0), (45.25, 133.75, 0.0)],
            [(135.75, 39.25, 0.0), (122.25, 76.75, 0.0), (127.75, 99.25, 0.0), (115.25, 124.25, 0.0), (34.75, 78.25, 0.0)],
            (34.75, 78.25, 0.0),
        ),
        (
            2,
            "island/bajing-continuous-20261127-v001/scene.bin",
            (70.00000000000001, 205.0, 0.0),
            [(200.41666666666666, 166.66666666666669, 0.0), (240.0, 209.58333333333331, 0.0), (272.50000000000006, 104.16666666666667, 0.0), (145.0, 289.1666666666667, 0.0)],
            [(198.33333333333334, -12.5, 0.0), (200.0, 440.0, 0.0)],
            (198.33333333333334, -12.5, 0.0),
        ),
        (
            16,
            "palace-gallery/palace-gallery-hd4-20261202-v001/scene.bin",
            (58.25, 100.25, 0.0),
            [(36.25, 20.25, 0.0), (31.25, 58.25, 0.0), (90.25, 37.25, 0.0), (102.25, 93.25, 0.0), (76.25, 138.25, 0.0), (28.25, 134.25, 0.0)],
            [(16.25, 36.25, 0.0), (19.25, 124.25, 0.0), (35.25, 38.25, 0.0), (112.25, 93.25, 0.0), (60.25, 186.25, 0.0)],
            (112.25, 93.25, 0.0),
        ),
        (
            22,
            "xuanyuan-tomb-f3/xuanyuan-tomb-f3-hd4x-20261202-v004/scene.bin",
            (58.25, 74.25, 0.0),
            [(22.25, 88.25, 0.0), (56.25, 16.25, 0.0), (102.25, 98.25, 0.0), (82.25, 144.25, 0.0), (64.25, 160.25, 0.0), (42.25, 124.25, 0.0)],
            [(80.25, 44.25, 0.0), (22.25, 68.25, 0.0), (56.25, 56.25, 0.0), (64.25, 136.25, 0.0), (60.25, 186.25, 0.0)],
            (64.25, 136.25, 0.0),
        ),
        (
            23,
            "beihai-beach/beihai-beach-hd4x-20261202-v001/scene.bin",
            (78.25, 58.25, 0.0),
            [(122.25, 78.25, 0.0), (132.25, 108.25, 0.0), (136.25, 144.25, 0.0), (53.25, 102.25, 0.0), (67.25, 139.25, 0.0), (94.25, 148.25, 0.0)],
            [(124.25, 28.25, 0.0), (58.25, 16.25, 0.0), (54.25, 44.25, 0.0), (96.25, 62.25, 0.0), (10.25, 80.25, 0.0)],
            (96.25, 62.25, 0.0),
        ),
        (
            24,
            "wuming-town/wuming-town-1to1-20261204/scene.bin",
            (86.25, 108.25, 0.0),
            [(55.25, 55.25, 0.0), (45.25, 32.25, 0.0), (30.25, 174.25, 0.0), (166.25, 184.25, 0.0), (204.25, 134.25, 0.0), (232.25, 124.25, 0.0), (198.25, 56.25, 0.0)],
            [(222.25, 54.25, 0.0), (160.25, 150.25, 0.0), (136.25, 34.25, 0.0), (90.25, 142.25, 0.0), (48.25, 148.25, 0.0), (120.25, 196.25, 0.0), (0.25, 100.25, 0.0)],
            (136.25, 34.25, 0.0),
        ),
        (
            8200,
            "map08200/pc08200-hd4x-20261202/scene.bin",
            (62.25, 56.25, 0.0),
            [(58.25, 19.25, 0.0), (98.25, 96.25, 0.0), (56.25, 86.25, 0.0), (22.25, 72.25, 0.0), (48.25, 140.25, 0.0), (55.25, 158.25, 0.0)],
            [(60.25, 10.25, 0.0), (86.25, 98.25, 0.0), (66.25, 90.25, 0.0), (70.25, 134.25, 0.0), (62.25, 156.25, 0.0), (60.25, 188.25, 0.0), (71.75, 65.25, 0.0), (32.75, 93.25, 0.0), (69.25, 115.75, 0.0), (54.75, 156.25, 0.0)],
            (66.25, 90.25, 0.0),
        ),
        (
            25,
            "taoliu-forest/taoliu-forest-hd4x-20261202/scene.bin",
            (57.875, 67.5, 0.0),
            [(85.21875, 19.375, 0.0), (81.0, 28.75, 0.0), (92.875, 68.125, 0.0), (90.53125, 130.0, 0.0), (70.375, 52.5, 0.0)],
            [(83.5, 6.875, 0.0), (12.25, 121.25, 0.0), (70.375, 71.25, 0.0), (44.75, 71.25, 0.0), (92.5625, 97.5, 0.0)],
            (70.375, 71.25, 0.0),
        ),
        (
            1007,
            "map01007/pc01007-hd8x-2048-20261202/scene.bin",
            (64.0, 112.1875, 0.0),
            [(79.625, 120.0, 0.0), (112.125, 118.125, 0.0), (107.28125, 83.75, 0.0), (120.25, 43.125, 0.0), (116.8125, 160.3125, 0.0)],
            [(115.875, 14.0625, 0.0), (75.25, 92.1875, 0.0), (50.25, 32.0, 0.0), (106.5, 193.75, 0.0), (54.9375, 140.625, 0.0)],
            (75.25, 92.1875, 0.0),
        ),
        (
            9000,
            "map09000/pc09000-shoreline-v006-runtime2048-20261204/scene.bin",
            (85.0, 172.00000000000003, 0.0),
            [(100.0, 12.000000000000002, 0.0), (16.500000000000025, 168.50000000000003, 0.0), (273.0, 253.5, 0.0), (288.0, 269.0, 0.0)],
            [(272.0, 83.00000000000001, 0.0), (233.5, 108.0, 0.0), (143.0, 81.5, 0.0), (190.0, 150.0, 0.0)],
            (190.0, 150.0, 0.0),
        ),
        (
            15000,
            "map15000/pc15000-spring-393-7680x9192-20261202/scene.bin",
            (42.5, 32.0, 0.0),
            [(24.375, 22.5, 0.0), (36.5625, 57.5, 0.0), (60.0, 13.75, 0.0), (57.1875, 41.875, 0.0), (87.5, 55.0, 0.0)],
            [(153.75, 10.0, 0.0), (91.25, 3.125, 0.0), (128.75, 75.0, 0.0), (103.75, 88.75, 0.0), (48.75, 62.5, 0.0)],
            (48.75, 62.5, 0.0),
        ),
        (
            23007,
            "map23007/pc23007-hd4x-v003-495-492/scene.bin",
            (75.625, 108.75, 0.0),
            [(88.125, 58.125, 0.0), (51.875, 90.0, 0.0), (38.125, 200.0, 0.0), (116.875, 72.5, 0.0), (264.375, 81.25, 0.0)],
            [(20.0, 37.5, 0.0), (20.0, 218.75, 0.0), (44.375, 130.625, 0.0), (119.375, 106.25, 0.0), (210.0, 87.5, 0.0)],
            (44.375, 130.625, 0.0),
        ),
        (
            26,
            "yunqi-island/yunqi-island-hd8x-20261127/scene.bin",
            (191.0, 137.5, 0.0),
            [(177.25, 148.125, 0.0), (206.3125, 63.75, 0.0), (56.625, 70.0, 0.0), (246.0, 244.0625, 0.0), (70.6875, 241.875, 0.0)],
            [(171.625, 65.625, 0.0), (179.125, 127.5, 0.0), (193.65625, 253.4375, 0.0), (143.5, 285.625, 0.0), (15.375, 140.625, 0.0)],
            (193.65625, 253.4375, 0.0),
        ),
        (
            1,
            "main/rebuild-20261204-hd4x-pure-q/scene.bin",
            (64.0, 150.0, 0.0),
            [(132.5, 35.0, 0.0), (96.0, 208.0, 0.0), (140.625, 273.75, 0.0), (28.0, 240.0, 0.0), (21.0, 266.0, 0.0), (11.0, 131.0, 0.0), (20.0, 29.0, 0.0)],
            [(96.0, 56.0, 0.0), (48.0, 32.0, 0.0), (103.75, 140.0, 0.0), (122.5, 208.0, 0.0), (120.0, 240.0, 0.0), (72.0, 240.0, 0.0)],
            (72.0, 240.0, 0.0),
        ),
        (
            27,
            "taixuan-temple/taixuan-temple-dual-20261127-v001/scene.bin",
            (76.25, 82.5, 0.0),
            [(15.0, 22.5, 0.0), (27.5, 45.0, 0.0), (50.0, 77.5, 0.0), (117.5, 47.5, 0.0), (72.5, 117.5, 0.0), (116.25, 116.25, 0.0)],
            [(50.0, 55.0, 0.0), (50.0, 105.0, 0.0), (46.25, 62.5, 0.0), (100.0, 87.5, 0.0), (125.0, 121.25, 0.0), (80.0, 3.90625, 0.0)],
            (100.0, 87.5, 0.0),
        ),
        (
            2000,
            "map02000/map09-02000-1to1-20261204/scene.bin",
            (240.0, 248.0, 0.0),
            [(356.0, 225.0, 0.0), (256.0, 80.0, 0.0), (168.0, 164.0, 0.0), (126.0, 84.0, 0.0), (84.0, 104.0, 0.0), (56.0, 256.0, 0.0)],
            [(336.0, 64.0, 0.0), (272.0, 184.0, 0.0), (216.0, 168.0, 0.0), (96.0, 168.0, 0.0), (16.0, 160.0, 0.0)],
            (216.0, 168.0, 0.0),
        ),
        (
            4000,
            "map04000/pc04000-hd4x-20261202-v001/scene.bin",
            (160.0, 112.0, 0.0),
            [(246.0, 170.0, 0.0), (192.0, 72.0, 0.0), (118.0, 168.0, 0.0), (80.0, 192.0, 0.0), (80.0, 48.0, 0.0), (8.0, 114.0, 0.0), (24.0, 168.0, 0.0)],
            [(240.0, 64.0, 0.0), (208.0, 160.0, 0.0), (124.0, 104.0, 0.0), (64.0, 88.0, 0.0), (60.0, 208.0, 0.0)],
            (124.0, 104.0, 0.0),
        ),
        (
            6000,
            "map06000/pc06000-lindi-hd4x-nearfix-20261205/scene.bin",
            (56.0, 60.0, 0.0),
            [(86.0, 80.0, 0.0), (74.0, 40.0, 0.0), (72.0, 127.0, 0.0), (50.0, 80.0, 0.0), (26.0, 80.0, 0.0), (8.0, 18.0, 0.0)],
            [(84.0, 20.0, 0.0), (64.0, 80.0, 0.0), (60.0, 104.0, 0.0), (40.0, 80.0, 0.0), (48.0, 4.0, 0.0), (48.0, 156.0, 0.0)],
            (64.0, 80.0, 0.0),
        ),
        (
            11005,
            "map11005/pc11005-full-density-20261204-v001/scene.bin",
            (80.0, 23.5, 0.0),
            [(80.9815, 39.9547, 0.0), (133.9815, 80.4547, 0.0), (148.4815, 167.4547, 0.0), (80.9815, 163.4547, 0.0), (35.9815, 150.4547, 0.0), (151.9815, 271.9547, 0.0), (42.9815, 258.9547, 0.0)],
            [(189.9815, 146.4547, 0.0), (23.4815, 169.9547, 0.0), (119.9815, 166.4547, 0.0), (119.9815, 316.4547, 0.0)],
            (119.9815, 166.4547, 0.0),
        ),
        (
            24000,
            "map24000/festival24000hd4xnf1s499m496/scene.bin",
            (-16.5, 5.5, 0.0),
            [(60.5, -63.25, 0.0), (37.125, -38.5, 0.0), (11.0, 12.375, 0.0), (-19.25, 4.125, 0.0), (-50.875, 22.0, 0.0), (-64.625, 0.0, 0.0)],
            [(55.0, -16.5, 0.0), (11.0, 33.0, 0.0), (22.0, -44.0, 0.0), (-33.0, -38.5, 0.0), (72.875, 0.0, 0.0), (-72.875, 0.0, 0.0)],
            (11.0, 33.0, 0.0),
        ),
        (
            60000,
            "map60000/pc60000-double-halls-hd4x-close-detail-20261204/scene.bin",
            (40.0, 70.0, 0.0),
            [(42.5, 112.5, 0.0), (50.0, 130.0, 0.0), (35.0, 30.0, 0.0), (62.5, 75.0, 0.0), (61.25, 100.0, 0.0), (77.5, 47.5, 0.0), (76.25, 106.25, 0.0), (97.5, 80.0, 0.0)],
            [(75.0, 90.0, 0.0), (47.5, 87.5, 0.0), (80.0, 32.5, 0.0), (80.0, 135.0, 0.0), (10.0, 70.0, 0.0), (25.0, 130.0, 0.0)],
            (75.0, 90.0, 0.0),
        ),
        (
            23000,
            "map23000/pc23000-hd-20261202-v003/scene.bin",
            (66.0, 106.0, 0.0),
            [(30.5, 64.5, 0.0), (61.5, 30.0, 0.0), (18.0, 144.0, 0.0), (68.0, 74.0, 0.0), (106.0, 35.5, 0.0), (212.0, 18.5, 0.0), (132.0, 88.0, 0.0), (184.0, 140.0, 0.0)],
            [(6.0, 96.0, 0.0), (22.0, 93.5, 0.0), (110.0, 22.0, 0.0), (146.5, 62.0, 0.0), (96.0, 108.0, 0.0), (200.0, 136.0, 0.0), (112.0, 184.0, 0.0), (1.0, 96.0, 0.0)],
            (146.5, 62.0, 0.0),
        ),
        (
            11000,
            "map11000/map03-festivals-v001/scene.bin",
            (76.0, 78.0, 0.0),
            [(145.0, 16.0, 0.0), (135.0, 144.0, 0.0), (92.0, 42.0, 0.0), (93.0, 142.0, 0.0), (50.0, 174.0, 0.0), (27.0, 168.0, 0.0), (24.0, 24.0, 0.0), (38.0, 92.0, 0.0)],
            [(156.0, 110.0, 0.0), (70.0, 200.0, 0.0), (128.0, 78.0, 0.0), (90.0, 108.0, 0.0), (104.0, 156.0, 0.0), (20.0, 72.0, 0.0), (80.0, 216.0, 0.0), (4.0, 110.0, 0.0)],
            (90.0, 108.0, 0.0),
        ),
        (
            28,
            "wulong-cavern/map20-wulong-hd-20261202-v003/scene.bin",
            (56.0, 78.0, 0.0),
            [(43.0, 12.0, 0.0), (22.5, 68.0, 0.0), (46.0, 114.0, 0.0), (72.0, 53.0, 0.0), (81.5, 68.0, 0.0), (62.0, 138.0, 0.0)],
            [(44.0, 32.0, 0.0), (44.0, 66.0, 0.0), (82.0, 88.0, 0.0), (68.0, 88.0, 0.0), (32.0, 136.0, 0.0), (48.0, 152.0, 0.0), (6.0, 80.0, 0.0), (52.0, 56.0, 0.0), (84.0, 68.0, 0.0), (72.0, 70.0, 0.0), (48.0, 102.0, 0.0)],
            (44.0, 66.0, 0.0),
        ),
        (
            1000,
            "map01000/pc01000-lowland-near-detail-v2-20261204/scene.bin",
            (13.000001953125008, -10.00000976562498, 0.0),
            [(-33.0, -2.0, 0.0), (4.0, 118.0, 0.0), (2.0, 146.0, 0.0), (23.0, 102.0, 0.0), (82.0, -22.0, 0.0), (-58.0, -126.0, 0.0), (-86.0, -114.0, 0.0), (-18.0, -144.0, 0.0), (-30.0, 82.0, 0.0)],
            [(-8.0, 0.0, 0.0), (0.0, -80.0, 0.0), (8.0, 60.0, 0.0), (52.0, -64.0, 0.0), (68.0, 36.0, 0.0), (-64.0, 4.0, 0.0), (-78.0, -72.0, 0.0), (97.0, 0.0, 0.0), (-97.0, 0.0, 0.0)],
            (-8.0, 0.0, 0.0),
        ),
        (
            50001,
            "map50001/pc50001-spring-hd4x-20261204-v004/scene.bin",
            (44.0, 68.0, 0.0),
            [(12.0, 10.0, 0.0), (24.0, 26.0, 0.0), (72.5, 20.5, 0.0), (20.5, 113.0, 0.0), (70.0, 110.0, 0.0), (96.0, 102.0, 0.0), (74.0, 142.0, 0.0)],
            [(100.0, 40.0, 0.0), (40.0, 146.0, 0.0), (8.0, 68.0, 0.0), (94.0, 122.0, 0.0), (64.0, 176.0, 0.0), (2.0, 80.0, 0.0)],
            (94.0, 122.0, 0.0),
        ),
        (
            29,
            "fenghuang-mountain/map04-fenghuang-hd8000-20261128/scene.bin",
            (88.0, 120.0, 0.0),
            [(20.0, 104.0, 0.0), (36.0, 34.0, 0.0), (66.0, 92.0, 0.0), (138.0, 56.0, 0.0), (130.0, 156.0, 0.0), (154.0, 110.0, 0.0), (199.0, 110.0, 0.0), (214.0, 202.0, 0.0), (224.5, 242.0, 0.0)],
            [(174.0, 102.0, 0.0), (120.0, 110.0, 0.0), (80.0, 88.0, 0.0), (224.5, 233.5, 0.0), (78.0, 168.0, 0.0), (212.0, 62.0, 0.0), (220.0, 24.0, 0.0), (128.0, 253.0, 0.0), (2.0, 128.0, 0.0)],
            (174.0, 102.0, 0.0),
        ),
        (
            40140,
            "map40140/pc40140-hd4x-20261202/scene.bin",
            (48.0, 64.0, 0.0),
            [(63.5, 14.0, 0.0), (73.5, 37.5, 0.0), (87.5, 68.5, 0.0), (44.0, 118.0, 0.0), (80.5, 83.0, 0.0), (17.5, 58.0, 0.0), (10.5, 46.0, 0.0), (30.0, 90.0, 0.0)],
            [(66.0, 24.0, 0.0), (36.0, 14.0, 0.0), (60.0, 42.0, 0.0), (34.0, 110.0, 0.0), (74.0, 116.0, 0.0), (48.0, 148.0, 0.0), (2.0, 80.0, 0.0)],
            (34.0, 110.0, 0.0),
        ),
        (
            30,
            "map14-courtyard/pc08000-map14-courtyard-hd-v001/scene.bin",
            (52.0, 116.0, 0.0),
            [(136.75, 5.25, 0.0), (6.75, 185.25, 0.0), (6.75, 47.25, 0.0), (132.75, 139.25, 0.0), (56.75, 111.25, 0.0), (64.75, 5.25, 0.0)],
            [(142.75, 1.25, 0.0), (2.75, 189.25, 0.0), (142.75, 147.25, 0.0), (2.75, 43.25, 0.0), (88.75, 73.25, 0.0), (78.75, 189.25, 0.0)],
            (88.75, 73.25, 0.0),
        ),
        (
            3000,
            "map03000/pc03000-festivals-hd8-20261205-v001/scene.bin",
            (134.0, 74.0, 0.0),
            [(150.75, 89.25, 0.0), (32.75, 5.25, 0.0), (54.75, 133.25, 0.0), (112.75, 17.25, 0.0), (64.75, 65.25, 0.0), (112.75, 133.25, 0.0)],
            [(158.75, 1.25, 0.0), (2.75, 157.25, 0.0), (158.75, 157.25, 0.0), (2.75, 1.25, 0.0), (80.75, 79.25, 0.0), (158.75, 79.25, 0.0)],
            (80.75, 79.25, 0.0),
        ),
        (
            7001,
            "map07001/pc07001-festivals-20261123-v001/scene.bin",
            (100.0, 72.0, 0.0),
            [(148.75, 79.25, 0.0), (12.75, 15.25, 0.0), (42.75, 183.25, 0.0), (54.75, 95.25, 0.0), (128.75, 165.25, 0.0), (92.75, 27.25, 0.0)],
            [(158.75, 1.25, 0.0), (2.75, 189.25, 0.0), (158.75, 161.25, 0.0), (2.75, 29.25, 0.0), (68.75, 109.25, 0.0), (150.75, 81.25, 0.0)],
            (68.75, 109.25, 0.0),
        ),
        (
            8001,
            "map08001/pc08001-hd4x-20261124-v001/scene.bin",
            (50.0, 134.0, 0.0),
            [(104.75, 105.25, 0.0), (60.75, 177.25, 0.0), (22.75, 105.25, 0.0), (60.75, 39.25, 0.0), (64.75, 129.25, 0.0), (58.75, 81.25, 0.0)],
            [(158.75, 1.25, 0.0), (2.75, 221.25, 0.0), (158.75, 167.25, 0.0), (2.75, 55.25, 0.0), (98.75, 85.25, 0.0), (90.75, 221.25, 0.0)],
            (98.75, 85.25, 0.0),
        ),
        (
            33009,
            "map33009/pc33009-festivals-20261123-v001/scene.bin",
            (81.0, 78.0, 0.0),
            [(120.75, 71.25, 0.0), (40.75, 133.25, 0.0), (46.75, 19.25, 0.0), (106.75, 135.25, 0.0), (60.75, 77.25, 0.0), (104.75, 25.25, 0.0)],
            [(126.75, 1.25, 0.0), (2.75, 157.25, 0.0), (126.75, 129.25, 0.0), (2.75, 29.25, 0.0), (52.75, 93.25, 0.0), (112.75, 65.25, 0.0)],
            (52.75, 93.25, 0.0),
        ),
        (
            41081,
            "map41081/pc41081-festivals-20261123-v001/scene.bin",
            (52.0, 66.0, 0.0),
            [(88.75, 81.25, 0.0), (34.75, 3.25, 0.0), (18.75, 69.25, 0.0), (52.75, 119.25, 0.0), (78.75, 31.25, 0.0), (56.75, 61.25, 0.0)],
            [(94.75, 1.25, 0.0), (2.75, 125.25, 0.0), (94.75, 97.25, 0.0), (2.75, 29.25, 0.0), (38.75, 79.25, 0.0), (80.75, 49.25, 0.0)],
            (38.75, 79.25, 0.0),
        ),
        (
            31,
            "dieyun-pass/dieyun-pass-hd4x-20261203/scene.bin",
            (13.578734, 65.489711, 0.0),
            [(37.13579, 91.192109, 0.0), (48.760011, 114.838313, 0.0), (53.080512, 85.743206, 0.0), (58.944064, 56.236843, 0.0), (71.802709, 44.824989, 0.0), (85.690057, 73.406048, 0.0), (94.228201, 74.022903, 0.0)],
            [(110.0, 4.0, 0.0), (110.0, 140.0, 0.0), (106.0, 72.0, 0.0), (58.0, 34.0, 0.0), (30.0, 24.0, 0.0), (26.0, 118.0, 0.0), (58.0, 118.0, 0.0), (-6.0, 72.0, 0.0)],
            (106.0, 72.0, 0.0),
        ),
        (
            7000,
            "map07000/pc07000-hd4x-20261202/scene.bin",
            (123.75, 110.25, 0.0),
            [(45.75, 62.25, 0.0), (85.75, 85.25, 0.0), (148.75, 38.25, 0.0), (144.75, 72.25, 0.0), (199.75, 118.25, 0.0), (190.75, 173.25, 0.0), (166.75, 187.25, 0.0), (125.75, 208.25, 0.0), (105.75, 251.25, 0.0), (51.75, 185.25, 0.0), (47.75, 233.25, 0.0), (31.75, 136.25, 0.0)],
            [(201.75, 45.25, 0.0), (211.75, 140.25, 0.0), (123.75, 36.25, 0.0), (80.75, 120.25, 0.0), (118.75, 192.25, 0.0), (165.75, 66.25, 0.0), (205.75, 175.25, 0.0), (78.75, 195.25, 0.0), (118.75, 145.25, 0.0), (123.75, 276.25, 0.0), (1.75, 130.25, 0.0)],
            (118.75, 145.25, 0.0),
        ),
        (
            32,
            "luting-ferry/luting-ferry-v003-20261204/scene.bin",
            (16.5625, 7.875, 0.0),
            [(45.6875, 12.375, 0.0), (26.625, 21.75, 0.0), (32.625, 32.375, 0.0), (38.875, 44.125, 0.0), (46.8125, 53.25, 0.0), (53.25, 67.5, 0.0), (56.375, 80.3125, 0.0), (57.125, 83.125, 0.0), (63.9375, 84.375, 0.0), (50.4375, 110.0, 0.0), (74.0, 115.3125, 0.0), (60.2875, 50.5, 0.0), (58.66625, 60.375, 0.0)],
            [(37.9375, 59.9375, 0.0), (61.25, 33.8125, 0.0), (30.9375, 82.25, 0.0), (23.6875, 103.75, 0.0), (31.625, 19.5625, 0.0), (67.25, 87.625, 0.0), (59.8125, 82.6875, 0.0), (54.5725, 55.0625, 0.0), (45.0, 124.0, 0.0), (6.0, 60.0, 0.0)],
            (37.9375, 59.9375, 0.0),
        ),
        (
            33,
            "chitao-market/chitao-market-hd4x-20261204/scene.bin",
            (27.421875, 16.25, 0.0),
            [(50.828125, 23.3125, 0.0), (79.71875, 30.65625, 0.0), (98.578125, 36.46875, 0.0), (107.171875, 73.546875, 0.0), (98.265625, 92.203125, 0.0), (87.1875, 128.875, 0.0), (54.140625, 130.3125, 0.0), (57.765625, 114.15625, 0.0), (61.90625, 76.140625, 0.0), (28.140625, 72.203125, 0.0)],
            [(74.125, 75.625, 0.0), (106.03125, 39.578125, 0.0), (108.734375, 104.0, 0.0), (69.46875, 111.984375, 0.0), (86.046875, 122.65625, 0.0), (69.265625, 11.078125, 0.0), (51.03125, 142.125, 0.0), (64.0, 155.0, 0.0), (7.5, 75.0, 0.0)],
            (74.125, 75.625, 0.0),
        ),
        (
            34,
            "waterfall-town/pc01000-map01-native-20261204/scene.bin",
            (111.0, 167.5, 0.0),
            [(220.0, 176.0, 0.0), (171.0, 181.0, 0.0), (168.0, 92.0, 0.0), (203.0, 62.0, 0.0), (134.0, 179.0, 0.0), (154.0, 244.0, 0.0), (195.0, 250.0, 0.0), (173.0, 280.0, 0.0), (104.0, 284.0, 0.0), (69.0, 286.0, 0.0), (56.0, 236.0, 0.0), (126.0, 132.0, 0.0), (88.0, 50.0, 0.0), (47.0, 58.0, 0.0), (137.0, 26.0, 0.0)],
            [(186.5, 25.0, 0.0), (127.125, 200.0, 0.0), (80.25, 260.0, 0.0), (184.0, 105.0, 0.0), (166.0, 210.0, 0.0), (76.0, 170.0, 0.0), (92.0, 188.0, 0.0), (84.0, 300.0, 0.0), (130.0, 316.0, 0.0), (16.0, 156.5, 0.0)],
            (127.125, 200.0, 0.0),
        ),
        (
            35,
            "windmoon-garden/pc07000-spring-255-20261203-v001/scene.bin",
            (101.75, 130.25, 0.0),
            [(147.75, 130.25, 0.0), (126.75, 87.75, 0.0), (123.75, 164.75, 0.0), (46.25, 63.75, 0.0), (85.75, 87.25, 0.0), (150.75, 29.25, 0.0), (164.75, 25.75, 0.0), (170.25, 138.75, 0.0), (201.75, 116.75, 0.0), (192.75, 178.75, 0.0), (164.25, 188.25, 0.0), (126.75, 215.75, 0.0), (88.25, 257.75, 0.0), (54.75, 192.25, 0.0), (45.25, 227.25, 0.0), (28.25, 177.75, 0.0)],
            [(200.25, 41.25, 0.0), (121.75, 36.75, 0.0), (186.25, 152.75, 0.0), (142.75, 247.25, 0.0), (80.75, 124.25, 0.0), (41.75, 247.25, 0.0), (130.25, 129.25, 0.0), (144.25, 100.25, 0.0), (143.75, 159.75, 0.0), (110.75, 159.75, 0.0), (160.25, 65.75, 0.0), (70.25, 42.75, 0.0), (216.25, 120.75, 0.0), (32.75, 170.75, 0.0), (123.75, 276.25, 0.0), (1.75, 130.25, 0.0)],
            (130.25, 129.25, 0.0),
        ),
    ],
)
def test_batch_20261129_maps_strict_nav_and_approach_pathfinding(
    nav_context, scene_id, nav_fragment, expected_spawn, walk_targets, blocked_points, approach_target
):
    tables, meshes = nav_context
    row = tables["BaseScene"].get(scene_id)
    assert row is not None and nav_fragment in row.nav_bin_file
    spawn = (row.spawn_x, row.spawn_y, row.spawn_z)
    assert spawn == pytest.approx(expected_spawn, abs=1e-9)

    mesh = meshes[scene_id]
    assert mesh.versioned_mask and mesh.mask is not None
    assert mesh.snap(spawn) == pytest.approx(spawn, abs=1e-9)

    for target in walk_targets:
        path = mesh.find_path(spawn, target)
        assert path is not None and len(path) >= 2
        assert path[0] == pytest.approx(spawn, abs=1e-6)
        assert path[-1] == pytest.approx(target, abs=1e-6)
        assert all(mesh.validate_move(a, b)[0] for a, b in zip(path, path[1:]))

    for blocked in blocked_points:
        assert mesh.snap(blocked) is None
        assert mesh.find_path(spawn, blocked) is None

    approach = mesh.find_approach_path(spawn, approach_target)
    assert approach is not None and len(approach) >= 2
    assert mesh.snap(approach[-1]) is not None
    assert all(mesh.validate_move(a, b)[0] for a, b in zip(approach, approach[1:]))
