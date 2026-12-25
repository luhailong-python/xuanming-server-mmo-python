"""Read flat Detour MSET maps and strict walkability masks in server Z-up coordinates."""

from __future__ import annotations

import heapq
import hashlib
import logging
import math
import re
import struct
from bisect import bisect_left, bisect_right
from collections import defaultdict, deque
from dataclasses import dataclass
from importlib.resources import files
from pathlib import PurePosixPath

logger = logging.getLogger(__name__)

Point = tuple[float, float, float]
_MSET = struct.Struct("<3i4x9d2i")
_TILE = struct.Struct("<Qi4x")
_HEADER = struct.Struct("<4H2i7H2x6d")
_VERTEX = struct.Struct("<3d")
_POLY = struct.Struct("<I12HHBB")
_BV_NODE = struct.Struct("<6Hi")
_MAGIC = 0x4D534554
_EXTERNAL = 0x8000
_SIDE_OFFSETS = {0: (1, 0), 2: (0, 1), 4: (-1, 0), 6: (0, -1)}
_EPS = 1e-8
_MAX_RAY_POLYS = 256
_MAX_PATH_POLYS = 4096
_MASK_TOLERANCE = 0.02  # 掩码格中心与它的最近可走点在每个轴上最多差这么远
_BIT_DIGITS = bytes.maketrans(b"\0\1", b"01")
DEFAULT_SPAWN: Point = (180.0, 200.0, 0.0)


@dataclass(frozen=True, slots=True)
class _Polygon:
    vertices: tuple[Point, ...]
    edges: tuple[tuple[Point, Point], ...]
    bounds: tuple[float, float, float, float]
    center: Point
    flags: int


@dataclass(frozen=True, slots=True)
class _GroundTile:
    first: int
    count: int
    lower: Point
    upper: Point
    nodes: tuple


@dataclass(frozen=True, slots=True)
class AuthoredNavBounds:
    min_x: float
    min_z: float
    width: float
    height: float
    ground_y: float

    @classmethod
    def from_bytes(cls, data: bytes) -> AuthoredNavBounds:
        if not 0 < len(data) <= 4096:
            raise ValueError("invalid authored navigation bounds size")
        try:
            fields = data.decode("ascii").split()
            if len(fields) != 7 or fields[:2] != ["ANAV", "1"]:
                raise ValueError("invalid authored navigation bounds header")
            values = tuple(map(float, fields[2:]))
        except (UnicodeDecodeError, ValueError) as exc:
            raise ValueError("invalid authored navigation bounds") from exc
        x, z, width, height, ground = values
        if (not all(map(math.isfinite, values)) or width <= 0 or height <= 0 or ground != 0
                or not math.isfinite(x + width) or not math.isfinite(z + height)
                or x + width <= x or z + height <= z):
            raise ValueError("invalid authored navigation geometry")
        return cls(*values)

    def contains(self, x: float, z: float) -> bool:
        return (math.isfinite(x) and math.isfinite(z) and self.min_x <= x < self.min_x + self.width
                and self.min_z <= z < self.min_z + self.height)


@dataclass(frozen=True, slots=True)
class NavMask:
    """Exact half-open walkability bitmap paired with a versioned nav mesh."""

    columns: int
    rows: int
    cell_size: float
    min_x: float
    min_z: float
    width: float
    height: float
    effective_x: float
    effective_z: float
    effective_width: float
    effective_height: float
    packed: bytes

    @classmethod
    def from_bytes(cls, payload: bytes) -> NavMask:
        try:
            fields = payload.decode("ascii").split()
        except UnicodeDecodeError as exc:
            raise ValueError("walkability mask is not ASCII") from exc
        if len(fields) != 14 or fields[:2] != ["FMASK", "1"]:
            raise ValueError("unsupported walkability mask header")
        try:
            columns, rows = int(fields[2]), int(fields[3])
            cell_size, min_x, min_z, width, height = map(float, fields[4:9])
            effective_x, effective_z, effective_width, effective_height = map(float, fields[9:13])
        except ValueError as exc:
            raise ValueError("invalid walkability mask geometry") from exc
        if (not 0 < columns <= 4096 or not 0 < rows <= 4096
                or not all(math.isfinite(value) for value in (
                    cell_size, min_x, min_z, width, height,
                    effective_x, effective_z, effective_width, effective_height,
                ))
                or cell_size <= 0 or width <= 0 or height <= 0
                or effective_width <= 0 or effective_height <= 0
                or columns != math.ceil(width / cell_size) or rows != math.ceil(height / cell_size)
                or effective_x < min_x or effective_z < min_z
                or effective_x + effective_width > min_x + width + 1e-9
                or effective_z + effective_height > min_z + height + 1e-9):
            raise ValueError("invalid walkability mask bounds")
        encoded = fields[13]
        cell_count = columns * rows
        if len(encoded) != ((cell_count + 7) // 8) * 2 or re.fullmatch(r"[0-9a-fA-F]+", encoded) is None:
            raise ValueError("invalid walkability mask bitmap")
        packed = bytes.fromhex(encoded)
        tail = (8 - cell_count % 8) % 8
        if packed[-1] & ((1 << tail) - 1):
            raise ValueError("nonzero padding in walkability mask")
        return cls(columns, rows, cell_size, min_x, min_z, width, height,
                   effective_x, effective_z, effective_width, effective_height, packed)

    def cell(self, col: int, row: int) -> bool:
        if not (0 <= col < self.columns and 0 <= row < self.rows):
            return False
        index = row * self.columns + col
        return bool(self.packed[index // 8] & (0x80 >> (index % 8)))

    def contains(self, x: float, z: float) -> bool:
        if (not math.isfinite(x) or not math.isfinite(z)
                or x < self.effective_x or z < self.effective_z
                or x >= self.effective_x + self.effective_width
                or z >= self.effective_z + self.effective_height):
            return False
        col = math.floor((x - self.min_x) / self.cell_size)
        row = self.rows - 1 - math.floor((z - self.min_z) / self.cell_size)
        return self.cell(col, row)

    def cell_bounds(self, col: int, row: int) -> tuple[float, float, float, float] | None:
        x0 = max(self.min_x + col * self.cell_size, self.effective_x)
        x1 = min(self.min_x + (col + 1) * self.cell_size, self.effective_x + self.effective_width)
        z0 = max(self.min_z + (self.rows - 1 - row) * self.cell_size, self.effective_z)
        z1 = min(self.min_z + (self.rows - row) * self.cell_size, self.effective_z + self.effective_height)
        return (x0, x1, z0, z1) if x0 < x1 and z0 < z1 else None

    def segment(self, x0: float, z0: float, x1: float, z1: float) -> bool:
        if not self.contains(x0, z0) or not self.contains(x1, z1):
            return False
        cuts = [0.0, 1.0]
        for first, last, origin in ((x0, x1, self.min_x), (z0, z1, self.min_z)):
            if first == last:
                continue
            low, high = sorted((first, last))
            for index in range(math.floor((low - origin) / self.cell_size) + 1,
                               math.floor((high - origin) / self.cell_size) + 1):
                fraction = (origin + index * self.cell_size - first) / (last - first)
                if 0 < fraction < 1:
                    cuts.append(fraction)
        cuts.sort()
        unique = [cuts[0]]
        for fraction in cuts[1:]:
            if abs(fraction - unique[-1]) > 1e-12:
                unique.append(fraction)
        previous_col = math.floor((x0 - self.min_x) / self.cell_size)
        previous_row = self.rows - 1 - math.floor((z0 - self.min_z) / self.cell_size)
        for first, last in zip(unique, unique[1:]):
            fraction = (first + last) * 0.5
            x = x0 + (x1 - x0) * fraction
            z = z0 + (z1 - z0) * fraction
            if not self.contains(x, z):
                return False
            col = math.floor((x - self.min_x) / self.cell_size)
            row = self.rows - 1 - math.floor((z - self.min_z) / self.cell_size)
            if col != previous_col and row != previous_row and not (
                self.cell(col, previous_row) and self.cell(previous_col, row)
            ):
                return False
            previous_col, previous_row = col, row
        end_col = math.floor((x1 - self.min_x) / self.cell_size)
        end_row = self.rows - 1 - math.floor((z1 - self.min_z) / self.cell_size)
        return (end_col == previous_col or end_row == previous_row
                or self.cell(end_col, previous_row) and self.cell(previous_col, end_row))


def navigation_contract(nav_bin_file: str) -> str:
    """Return the safety contract declared by a scene navigation path."""
    path = str(nav_bin_file).replace("\\", "/")
    if path.startswith("data/scene_nav_bin/current_maps/"):
        return "versioned_mask"
    if path.startswith("data/scene_nav_bin/authored_maps/"):
        return "authored_flat"
    return "legacy"


def _polygon(vertices, flags):
    count = len(vertices)
    edges = tuple(zip(vertices, vertices[1:] + vertices[:1]))
    x, y, z = zip(*vertices)
    if (any(a == b for a, b in edges) or sum(a[0] * b[1] - a[1] * b[0] for a, b in edges) <= 0
            or any(_cross(a, b, c) < -_EPS for a, b in edges for c in vertices)):
        raise ValueError("non-convex or degenerate Detour ground polygon")
    return _Polygon(vertices, edges, (min(x), min(y), max(x), max(y)),
                    (sum(x) / count, sum(y) / count, z[0]), flags)


def _cross(a, b, p) -> float:
    return (b[0] - a[0]) * (p[1] - a[1]) - (b[1] - a[1]) * (p[0] - a[0])


def _lerp(a: Point, b: Point, t: float) -> Point:
    return tuple(left + (right - left) * t for left, right in zip(a, b))


def _aligned(size: int) -> int:
    return (size + 7) & ~7


def _overlap(lo, hi, other_lo, other_hi):
    return all(a <= d and b >= c for a, b, c, d in zip(lo, hi, other_lo, other_hi))


def _crossing(start, end, low, high) -> tuple[float, float]:
    """线段（按 Z 升序）在 [low, high] 这一段里 X 的两端；水平线段给出整段。"""
    if start[0] == end[0]:
        return start[1], end[1]
    slope = (end[1] - start[1]) / (end[0] - start[0])
    return start[1] + (low - start[0]) * slope, start[1] + (high - start[0]) * slope


def _closest_edge(a, b, p):
    dx, dy = b[0] - a[0], b[1] - a[1]
    t = ((p[0] - a[0]) * dx + (p[1] - a[1]) * dy) / (dx * dx + dy * dy)
    return _lerp(a, b, max(0.0, min(1.0, t)))


def _closest(poly, p):
    if all(_cross(a, b, p) >= -_EPS for a, b in poly.edges):
        return p[0], p[1], poly.center[2]
    return min((_closest_edge(a, b, p) for a, b in poly.edges), key=lambda near: math.dist(near, p))


def _clip(poly, start, end):
    """Intersect a segment with a convex ground polygon's half-planes."""
    first, last = 0.0, 1.0
    exit_edge = None
    dx, dy = end[0] - start[0], end[1] - start[1]
    for i in range(-1, len(poly.edges) - 1):
        a, b = poly.edges[i]
        origin = _cross(a, b, start)
        direction = dx * (b[1] - a[1]) - dy * (b[0] - a[0])
        if abs(direction) < _EPS:
            if origin < 0:
                return None
            continue
        t = origin / direction
        if direction < 0:
            first = max(first, t)
        elif t < last:
            last, exit_edge = t, i % len(poly.edges)
        if first > last:
            return None
    return last, exit_edge


def _portal_overlap(a, b, c, d, side):
    # Side 0/4 lies on a fixed navigation X (server Y), 2/6 on a fixed nav Z.
    axis = 0 if side in (0, 4) else 1
    fixed = 1 - axis
    if max(abs(a[fixed] - point[fixed]) for point in (b, c, d)) > 0.01:
        return None
    lower = max(min(a[axis], b[axis]), min(c[axis], d[axis]))
    upper = min(max(a[axis], b[axis]), max(c[axis], d[axis]))
    if upper - lower <= 0.02:
        return None
    limits = sorted(((lower - a[axis]) / (b[axis] - a[axis]), (upper - a[axis]) / (b[axis] - a[axis])))
    # Detour compresses cross-tile portal extents to integer bytes, even on flat maps.
    return tuple(_lerp(a, b, int(max(0.0, min(1.0, t)) * 255) / 255) for t in limits)


class NavigationMesh:
    def __init__(self, polygons, portals, tiles, parameters, *, mask: NavMask | None = None,
                 versioned_mask: bool = False, authored_bounds: AuthoredNavBounds | None = None) -> None:
        self._polygons = tuple(polygons)
        self._portals = tuple(tuple(links) for links in portals)
        self._height = polygons[0].center[2]
        self._tiles = tiles
        self._quantization = parameters[3]
        self._origin = parameters[4:7]
        self._tile_width, self._tile_height = parameters[7:9]
        self.mask = mask
        self.versioned_mask = versioned_mask
        self.authored_bounds = authored_bounds
        self._poly_domains = self._build_poly_domains()
        self._mask_domains_key = None
        self._mask_domains: tuple[int, ...] = ()

    def _build_poly_domains(self) -> tuple[int, ...]:
        domains = [0] * len(self._polygons)
        next_label = 0
        for start_key, poly in enumerate(self._polygons):
            if domains[start_key] != 0 or not poly.flags:
                continue
            next_label += 1
            domains[start_key] = next_label
            queue = deque((start_key,))
            while queue:
                current = queue.popleft()
                for neighbor, _, _, _ in self._portals[current]:
                    if domains[neighbor] != 0 or not self._polygons[neighbor].flags:
                        continue
                    domains[neighbor] = next_label
                    queue.append(neighbor)
        return tuple(domains)

    def _get_mask_domains(self) -> tuple[int, ...]:
        mask = self.mask
        if mask is None:
            return ()
        if self._mask_domains_key is mask:
            return self._mask_domains
        cols, rows = mask.columns, mask.rows
        domains = [0] * (cols * rows)
        next_label = 0
        for row in range(rows):
            for col in range(cols):
                idx = row * cols + col
                if domains[idx] != 0 or not mask.cell(col, row) or mask.cell_bounds(col, row) is None:
                    continue
                next_label += 1
                domains[idx] = next_label
                queue = deque((idx,))
                while queue:
                    cur = queue.popleft()
                    cr, cc = divmod(cur, cols)
                    for dc, dr in ((1, 0), (-1, 0), (0, 1), (0, -1)):
                        nc, nr = cc + dc, cr + dr
                        if not mask.cell(nc, nr) or mask.cell_bounds(nc, nr) is None:
                            continue
                        nidx = nr * cols + nc
                        if domains[nidx] != 0:
                            continue
                        domains[nidx] = next_label
                        queue.append(nidx)
        self._mask_domains_key = mask
        self._mask_domains = tuple(domains)
        return self._mask_domains

    @classmethod
    def from_bytes(cls, data: bytes, *, mask: NavMask | None = None, versioned_mask: bool = False,
                   authored_bounds: AuthoredNavBounds | None = None):
        if len(data) < _MSET.size:
            raise ValueError("truncated MSET header")
        magic, version, count, *parameters = _MSET.unpack_from(data)
        max_tiles, max_polys = parameters[-2:]
        if (magic != _MAGIC or version != 1 or not 0 < count <= min(max_tiles, 4096)
                or max_polys < 1 or not all(math.isfinite(value) for value in parameters)
                or not all(parameters[index] > 0 for index in (3, 7, 8))):
            raise ValueError("unsupported MSET header")
        polygons, tile_refs, tiles, local_links = [], set(), {}, []
        external = defaultdict(list)
        height = None
        offset = _MSET.size
        for _ in range(count):
            if offset + _TILE.size > len(data):
                raise ValueError("truncated MSET tile header")
            ref, size = _TILE.unpack_from(data, offset)
            offset += _TILE.size
            if not ref or ref in tile_refs or size < _HEADER.size or offset + size > len(data):
                raise ValueError("invalid MSET tile range")
            tile_refs.add(ref)
            (tile_version, layer, poly_count, vertex_count, x, y, link_count, detail_count, detail_vertices,
             detail_triangles, bv_nodes, off_mesh, off_mesh_base, *bounds) = _HEADER.unpack_from(data, offset)
            expected = (_HEADER.size + vertex_count * _VERTEX.size + poly_count * _POLY.size + link_count * 16
                        + _aligned(detail_count * 6) + _aligned(detail_triangles * 4) + bv_nodes * 16)
            if (tile_version != 7 or layer or detail_vertices or off_mesh or off_mesh_base != poly_count
                    or poly_count != detail_count or not 0 < poly_count <= max_polys or not vertex_count
                    or (x, y) in tiles or size != expected or not all(math.isfinite(v) for v in bounds)
                    or any(lower > upper for lower, upper in zip(bounds[:3], bounds[3:]))):
                raise ValueError("only the original flat ground Detour tiles are supported")
            first_poly = len(polygons)
            tree_start = offset + size - bv_nodes * _BV_NODE.size
            nodes = tuple(_BV_NODE.iter_unpack(data[tree_start:offset + size]))
            if any(node[-1] >= poly_count or node[-1] < index - bv_nodes for index, node in enumerate(nodes)):
                raise ValueError("invalid Detour bounding-volume tree")
            tiles[x, y] = _GroundTile(first_poly, poly_count, tuple(bounds[:3]), tuple(bounds[3:]), nodes)
            vertex_offset = offset + _HEADER.size
            raw_vertices = tuple(_VERTEX.iter_unpack(data[vertex_offset:vertex_offset + vertex_count * _VERTEX.size]))
            vertices = tuple((nav_z, nav_x, nav_y) for nav_x, nav_y, nav_z in raw_vertices)
            if height is None:
                height = vertices[0][2]
            if any(not all(math.isfinite(v) for v in point) or point[2] != height for point in vertices):
                raise ValueError("unsupported non-flat Detour ground tile")
            poly_offset = vertex_offset + vertex_count * _VERTEX.size
            for local in range(poly_count):
                row = _POLY.unpack_from(data, poly_offset + local * _POLY.size)
                flags, corners, area_type = row[-3:]
                indices = row[1:1 + corners]
                if area_type >> 6 or not 3 <= corners <= 6 or any(key >= vertex_count for key in indices):
                    raise ValueError("invalid Detour polygon")
                polygon = _polygon(tuple(vertices[key] for key in indices), flags)
                poly = len(polygons)
                polygons.append(polygon)
                for edge_index, (edge, neighbor) in enumerate(zip(polygon.edges, row[7:7 + corners])):
                    if neighbor & _EXTERNAL:
                        side = neighbor & 0xFF
                        if side not in _SIDE_OFFSETS:
                            raise ValueError("invalid Detour tile side")
                        external[x, y, side].append((poly, edge_index, *edge))
                    elif neighbor:
                        if neighbor > poly_count or neighbor == local + 1:
                            raise ValueError("invalid Detour internal neighbor")
                        local_links.append((poly, first_poly + neighbor - 1, edge_index, *edge))
            offset += size
        if offset != len(data) or not any(poly.flags for poly in polygons):
            raise ValueError("MSET has trailing data or no walkable polygons")

        portals = [[] for _ in polygons]
        for start, end, edge, a, b in local_links:
            if polygons[start].flags and polygons[end].flags:
                if (b, a) not in polygons[end].edges:
                    raise ValueError("invalid Detour shared edge")
                portals[start].append((end, edge, a, b))
        for (x, y, side), edges in external.items():
            dx, dy = _SIDE_OFFSETS[side]
            neighbors = external.get((x + dx, y + dy, (side + 4) % 8), ())
            for start, edge, a, b in edges:
                if not polygons[start].flags:
                    continue
                for end, _, c, d in neighbors:
                    overlap = _portal_overlap(a, b, c, d, side) if polygons[end].flags else None
                    if overlap is not None:
                        portals[start].insert(0, (end, edge, *overlap))
        if authored_bounds is not None and abs(height - authored_bounds.ground_y) > 1e-6:
            raise ValueError("authored navigation ground mismatch")
        return cls(polygons, portals, tiles, parameters, mask=mask, versioned_mask=versioned_mask,
                   authored_bounds=authored_bounds)

    def _candidates(self, position):
        x, y, z = position
        lower, upper = (y - 2, z - 4, x - 2), (y + 2, z + 4, x + 2)
        ox, _, oz = self._origin
        first_x, last_x = (math.floor((point[0] - ox) / self._tile_width) for point in (lower, upper))
        first_y, last_y = (math.floor((point[2] - oz) / self._tile_height) for point in (lower, upper))
        yielded = 0
        for ty in range(first_y, last_y + 1):
            for tx in range(first_x, last_x + 1):
                tile = self._tiles.get((tx, ty))
                if tile is None or not _overlap(lower, upper, tile.lower, tile.upper):
                    continue
                for key in self._tile_candidates(tile, lower, upper):
                    if self._polygons[key].flags:
                        yield key
                        yielded += 1
                        if yielded >= 128:
                            return

    def _tile_candidates(self, tile, lower, upper):
        if not tile.nodes:
            for key in range(tile.first, tile.first + tile.count):
                x0, y0, x1, y1 = self._polygons[key].bounds
                if _overlap(lower, upper, (y0, self._height, x0), (y1, self._height, x1)):
                    yield key
            return

        def quantize(point, *, high=False):
            steps = (int(self._quantization * (max(lo, min(hi, p)) - lo) + high)
                     for p, lo, hi in zip(point, tile.lower, tile.upper))
            return tuple((step | 1) if high else (step & 0xFFFE) for step in steps)

        qmin, qmax = quantize(lower), quantize(upper, high=True)
        index = 0
        while index < len(tile.nodes):
            node = tile.nodes[index]
            overlap = _overlap(qmin, qmax, node[:3], node[3:6])
            key = node[-1]
            if key >= 0 and overlap:
                yield tile.first + key
            index += 1 if key >= 0 or overlap else -key

    def _nearest(self, position):
        if len(position) != 3 or not all(math.isfinite(v) for v in position):
            return None
        if abs(position[2] - self._height) >= 4:
            return None
        if self.mask is not None and (
            not self.mask.contains(position[1], position[0]) or abs(position[2]) > 0.2
        ):
            return None
        bounds = self.authored_bounds
        if bounds is not None and (not bounds.contains(position[1], position[0])
                                   or abs(position[2] - bounds.ground_y) > 0.02):
            return None
        nearest = self._nearest_raw(position)
        if nearest is None:
            return None
        key, snapped = nearest
        if self.mask is not None:
            if (not self.mask.contains(snapped[1], snapped[0])
                    or abs(snapped[1] - position[1]) > 0.02
                    or abs(snapped[0] - position[0]) > 0.02 or abs(snapped[2]) > 0.02):
                return None
            snapped = snapped[0], snapped[1], 0.0
        if bounds is not None and (not bounds.contains(snapped[1], snapped[0])
                                   or any(abs(a - b) > 0.02 for a, b in zip(snapped, position))
                                   or abs(snapped[2] - bounds.ground_y) > 0.02):
            return None
        return key, snapped

    def _nearest_raw(self, position):
        best = None
        for key in self._candidates(position):
            polygon = self._polygons[key]
            snapped = _closest(polygon, position)
            distance = math.dist(snapped, position)
            if best is None or distance < best[0]:
                best = distance, key, snapped
        return best[1:] if best is not None else None

    def _covers_mask_cell(self, col: int, row: int) -> bool:
        """格子中心的最近可走点是不是就在它自己身上。"""
        mask = self.mask
        bounds = mask.cell_bounds(col, row)
        if bounds is None:
            x = mask.min_x + (col + 0.5) * mask.cell_size
            z = mask.min_z + (mask.rows - row - 0.5) * mask.cell_size
        else:
            x0, x1, z0, z1 = bounds
            x, z = (x0 + x1) / 2, (z0 + z1) / 2
        nearest = self._nearest_raw((z, x, 0.0))
        return nearest is not None and all(
            abs(found - wanted) <= _MASK_TOLERANCE for found, wanted in zip(nearest[1], (z, x, 0.0)))

    def verify_mask_geometry(self) -> None:
        """Reject a mask whose cells disagree with the loaded navigation geometry.

        逐格做最近点查询，百万格的地图一张就要十几秒。中心落在可走多边形里的格子，最近点就是中心自己，不用查：先按多边形
        逐行填出这些格子，再只查两种——中心紧贴多边形边（在容差之内）的，和填出来与掩码不一样的。结论与逐格查相同。
        """
        mask = self.mask
        if mask is None:
            return
        columns, rows = mask.columns, mask.rows
        # 有效区里的列与行是连续的一段；行按 Z 从小到大排，与掩码的行号相反。
        across = [mask.cell_bounds(col, rows // 2) for col in range(columns)]
        upward = [mask.cell_bounds(columns // 2, row) for row in reversed(range(rows))]
        first_col = next((index for index, cell in enumerate(across) if cell), columns)
        first_line = next((index for index, cell in enumerate(upward) if cell), rows)
        xs = [(cell[0] + cell[1]) / 2 for cell in across if cell]
        zs = [(cell[2] + cell[3]) / 2 for cell in upward if cell]
        filled = bytearray(columns * rows)
        doubtful = set()
        if len(xs) * len(zs) < columns * rows:
            doubtful = {(col, row) for row in range(rows) for col in range(columns) if mask.cell_bounds(col, row) is None}
        reach = _MASK_TOLERANCE * 1.5  # 大于 0.02 的对角线，容差之内的点一定在这个距离里
        for polygon in self._polygons if abs(self._height) <= _MASK_TOLERANCE else ():
            if not polygon.flags:
                continue
            low, _, high, _ = polygon.bounds
            for line in range(bisect_left(zs, low - reach), bisect_right(zs, high + reach)):
                z, inside, near = zs[line], [], []
                for a, b in polygon.edges:
                    start, end = (a, b) if a[0] <= b[0] else (b, a)
                    if start[0] <= z <= end[0]:
                        inside += _crossing(start, end, z, z)
                    if start[0] <= z + reach and end[0] >= z - reach:
                        near += _crossing(start, end, max(start[0], z - reach), min(end[0], z + reach))
                row = rows - 1 - first_line - line
                left, right = bisect_left(xs, min(near) - reach), bisect_right(xs, max(near) + reach)
                begin, stop = (bisect_left(xs, min(inside)), bisect_right(xs, max(inside))) if inside else (right, right)
                if begin < stop:
                    offset = row * columns + first_col
                    filled[offset + begin:offset + stop] = b"\1" * (stop - begin)
                doubtful.update((first_col + index, row) for index in (*range(left, begin), *range(max(begin, stop), right)))
        for col, row in doubtful:
            if not filled[row * columns + col]:
                filled[row * columns + col] = self._covers_mask_cell(col, row)
        padding = -len(filled) % 8
        built = int(filled.translate(_BIT_DIGITS), 2) << padding
        different = f"{built ^ int.from_bytes(mask.packed):0{len(filled) + padding}b}"
        index = different.find("1")
        while index >= 0:
            row, col = divmod(index, columns)
            if self._covers_mask_cell(col, row) != mask.cell(col, row):
                raise ValueError("navigation geometry does not match walkability mask")
            index = different.find("1", index + 1)

    def snap(self, position: Point) -> Point | None:
        nearest = self._nearest(position)
        return nearest[1] if nearest is not None else None

    def _ray(self, first, start, target) -> float:
        current, seen = first, set()
        farthest = 0.0
        for _ in range(_MAX_RAY_POLYS):
            if current in seen:
                return 0.0
            interval = _clip(self._polygons[current], start, target)
            if interval is None:
                return farthest
            seen.add(current)
            fraction, edge = interval
            farthest = max(farthest, fraction)
            if edge is None:
                return 1.0
            hit = _lerp(start, target, fraction)
            for neighbor, portal_edge, a, b in self._portals[current]:
                if portal_edge != edge or a == b:
                    continue
                nearest = _closest_edge(a, b, hit)
                if math.hypot(nearest[0] - hit[0], nearest[1] - hit[1]) <= _EPS:
                    current = neighbor
                    break
            else:
                return farthest
        return 0.0

    def validate_move(self, start: Point, target: Point) -> tuple[bool, Point | None]:
        bounds = self.authored_bounds
        if bounds is not None and (len(target) != 3 or not all(map(math.isfinite, target))
                                   or abs(target[2] - bounds.ground_y) > 0.02
                                   or not bounds.contains(target[1], target[0])):
            return False, start
        nearest = self._nearest(start)
        if nearest is None:
            return False, None
        key, snapped = nearest
        if len(target) != 3 or not all(math.isfinite(v) for v in target):
            return False, snapped
        if self.mask is not None and (
            abs(target[2]) > 0.2 or not self.mask.segment(start[1], start[0], target[1], target[0])
        ):
            return False, start
        fraction = self._ray(key, snapped, target)
        if fraction <= 0.0:
            # 起点落在相邻多边形共边/共顶点上时，_nearest 可能选到背向射线的一侧；
            # 仅在零推进时从紧贴同一点(≤0.1mm)的共边多边形重试，不放宽跨墙容差。
            for alt_key in self._candidates(snapped):
                if alt_key == key:
                    continue
                alt_snapped = _closest(self._polygons[alt_key], snapped)
                if (abs(alt_snapped[0] - snapped[0]) > 1e-4
                        or abs(alt_snapped[1] - snapped[1]) > 1e-4
                        or abs(alt_snapped[2] - snapped[2]) > 0.02):
                    continue
                alt_fraction = self._ray(alt_key, alt_snapped, target)
                if alt_fraction > fraction:
                    fraction = alt_fraction
                    snapped = alt_snapped
                    if fraction == 1.0:
                        break
        if fraction == 1.0 and (accepted := self.snap(target)) is not None:
            return True, accepted
        length = math.dist(snapped, target)
        end = _lerp(snapped, target, max(0.0, fraction - 0.05 / length)) if length > 0.05 else snapped
        return False, self.snap(end) or snapped

    def find_path(self, start: Point, target: Point) -> tuple[Point, ...] | None:
        origin, destination = self._nearest(start), self._nearest(target)
        if origin is None or destination is None:
            return None
        first, start = origin
        last, target = destination
        if self._ray(first, start, target) == 1.0:
            path = (start, target) if start != target else (start,)
        else:
            def distance(key):
                return math.dist(self._polygons[key].center, target)

            costs, previous, closed = {first: 0.0}, {}, set()
            queue = [(distance(first), first)]
            closest = first
            best_distance = math.dist(_closest(self._polygons[first], target), target)
            while queue and len(closed) < _MAX_PATH_POLYS:
                _, current = heapq.heappop(queue)
                if current in closed:
                    continue
                if current == last:
                    closest = last
                    break
                closed.add(current)
                candidate_distance = math.dist(_closest(self._polygons[current], target), target)
                if candidate_distance < best_distance:
                    closest, best_distance = current, candidate_distance
                center = self._polygons[current].center
                for neighbor, _, a, b in self._portals[current]:
                    if neighbor in closed:
                        continue
                    cost = costs[current] + math.dist(center, self._polygons[neighbor].center)
                    if cost < costs.get(neighbor, math.inf):
                        costs[neighbor] = cost
                        previous[neighbor] = current, _lerp(a, b, 0.5)
                        heapq.heappush(queue, (cost + distance(neighbor), neighbor))

            if (self.mask is not None or self.authored_bounds is not None) and closest != last:
                return None
            point = target if closest == last else _closest(self._polygons[closest], target)
            raw_path = [point]
            while closest != first:
                parent, portal = previous[closest]
                # Avoid starting a smoothed segment exactly on a portal. Detour can
                # choose either incident polygon when snapping a boundary point.
                raw_path.append(_lerp(portal, self._polygons[closest].center, 0.01))
                raw_path.append(_lerp(portal, self._polygons[parent].center, 0.01))
                closest = parent
            raw_path.append(start)
            raw_path.reverse()
            path = self._straighten(raw_path)

        if self.authored_bounds is not None and (not path or path[-1] != target or any(
            not self.authored_bounds.contains(point[1], point[0])
            or abs(point[2] - self.authored_bounds.ground_y) > 0.02 for point in path
        )):
            return None
        if self.mask is not None:
            valid_path = (path and path[0] == start and path[-1] == target
                          and all(self.mask.segment(a[1], a[0], b[1], b[0])
                                  for a, b in zip(path, path[1:])))
            if not valid_path:
                return self._versioned_mask_path(start, target) if self.versioned_mask else None
        return path

    def _versioned_mask_path(self, start: Point, target: Point) -> tuple[Point, ...] | None:
        mask = self.mask
        if mask is None:
            return None
        total = mask.columns * mask.rows
        if total > 1048576:
            return None

        def index(point):
            col = math.floor((point[1] - mask.min_x) / mask.cell_size)
            row = mask.rows - 1 - math.floor((point[0] - mask.min_z) / mask.cell_size)
            return row * mask.columns + col

        first, goal = index(start), index(target)
        if first == goal:
            return (start, target) if self.validate_move(start, target)[0] else None

        def location(cell):
            if cell == first:
                return start
            if cell == goal:
                return target
            bounds = mask.cell_bounds(cell % mask.columns, cell // mask.columns)
            if bounds is None:
                return None
            x0, x1, z0, z1 = bounds
            return ((z0 + z1) / 2, (x0 + x1) / 2, 0.0)

        parent = [-1] * total
        parent[first] = first
        pending = deque((first,))
        steps = ((1, 0), (-1, 0), (0, 1), (0, -1))
        while pending and parent[goal] == -1:
            current = pending.popleft()
            point = location(current)
            if point is None:
                continue
            row, col = divmod(current, mask.columns)
            for dx, dy in steps:
                next_col, next_row = col + dx, row + dy
                if not mask.cell(next_col, next_row):
                    continue
                neighbor = next_row * mask.columns + next_col
                if parent[neighbor] != -1:
                    continue
                target_point = location(neighbor)
                if target_point is None or not self.validate_move(point, target_point)[0]:
                    continue
                parent[neighbor] = current
                pending.append(neighbor)
        if parent[goal] == -1:
            return None
        path = []
        cell = goal
        while cell != first:
            point = location(cell)
            if point is None:
                return None
            path.append(point)
            cell = parent[cell]
        path.append(start)
        path.reverse()
        return tuple(path)

    def _straighten(self, path):
        result = [path[0]]
        index = 0
        while index + 1 < len(path):
            nearest = self._nearest(path[index])
            if nearest is None:
                break
            key, start = nearest
            farthest = index
            while farthest + 1 < len(path) and self._ray(key, start, path[farthest + 1]) == 1.0:
                farthest += 1
            if farthest == index:
                break  # A partial path may be followed safely up to this point.
            if path[farthest] != result[-1]:
                result.append(path[farthest])
            index = farthest
        return tuple(result)

    def _validate_path_segments(self, path: tuple[Point, ...]) -> bool:
        return bool(path) and all(self.validate_move(a, b)[0] for a, b in zip(path, path[1:]))

    def _repair_corner_grazes(self, path: tuple[Point, ...]) -> tuple[Point, ...] | None:
        """修正贴近多边形外顶点的拐点擦墙，确保整条路径每段通过严格 validate_move（对齐 C++ RepairCornerGrazes）。"""
        if self._validate_path_segments(path):
            return path
        if len(path) <= 2:
            return None
        repaired = list(path)
        bounds_limit = self.authored_bounds
        for i in range(1, len(repaired) - 1):
            if self.validate_move(repaired[i - 1], repaired[i])[0] and self.validate_move(repaired[i], repaired[i + 1])[0]:
                continue
            orig = repaired[i]
            fixed = False
            for radius in (0.05, 0.12, 0.25, 0.4):
                for angle_idx in range(16):
                    rad = angle_idx * (math.pi / 8.0)
                    cand_z = bounds_limit.ground_y if bounds_limit is not None else orig[2]
                    cand = (orig[0] + math.sin(rad) * radius, orig[1] + math.cos(rad) * radius, cand_z)
                    snapped = self.snap(cand)
                    if snapped is None:
                        continue
                    if self.validate_move(repaired[i - 1], snapped)[0] and self.validate_move(snapped, repaired[i + 1])[0]:
                        repaired[i] = snapped
                        fixed = True
                        break
                if fixed:
                    break
        candidate = tuple(repaired)
        return candidate if self._validate_path_segments(candidate) else None

    def find_approach_path(self, start: Point, target: Point) -> tuple[Point, ...] | None:
        """贴近寻路：起点必须合法；终点在阻挡/越界/孤岛时，在起点连通域内求欧氏最近可走点并寻路。"""
        if (len(start) != 3 or len(target) != 3
                or not all(math.isfinite(v) for v in start)
                or not all(math.isfinite(v) for v in target)):
            return None
        origin = self._nearest(start)
        if origin is None:
            return None
        start_key, start_pos = origin

        if self.mask is not None:
            mask = self.mask
            domains = self._get_mask_domains()
            cols, rows = mask.columns, mask.rows
            start_col = math.floor((start_pos[1] - mask.min_x) / mask.cell_size)
            start_row = rows - 1 - math.floor((start_pos[0] - mask.min_z) / mask.cell_size)
            if not (0 <= start_col < cols and 0 <= start_row < rows):
                return None
            start_domain = domains[start_row * cols + start_col]
            if start_domain == 0:
                return None

            # 快速路径：目标可走且同连通域。
            if mask.contains(target[1], target[0]) and abs(target[2]) <= 0.2:
                t_col = math.floor((target[1] - mask.min_x) / mask.cell_size)
                t_row = rows - 1 - math.floor((target[0] - mask.min_z) / mask.cell_size)
                if 0 <= t_col < cols and 0 <= t_row < rows and domains[t_row * cols + t_col] == start_domain:
                    flat_target = (target[0], target[1], 0.0)
                    if math.hypot(start_pos[0] - flat_target[0], start_pos[1] - flat_target[1]) <= 0.05:
                        return (start_pos,)
                    direct = self.find_path(start_pos, flat_target)
                    if direct is not None:
                        return direct
                    return self._versioned_mask_path(start_pos, flat_target)

            best_cell = self._find_nearest_reachable_mask_cell(domains, start_domain, start_pos, target)
            if best_cell is None:
                return None
            best_col, best_row = best_cell
            bounds = mask.cell_bounds(best_col, best_row)
            if bounds is None:
                return None
            x0, x1, z0, z1 = bounds
            resolved = ((z0 + z1) / 2.0, (x0 + x1) / 2.0, 0.0)
            if best_col == start_col and best_row == start_row:
                if math.hypot(start_pos[0] - resolved[0], start_pos[1] - resolved[1]) <= 0.05:
                    return (start_pos,)
                ok, accepted = self.validate_move(start_pos, resolved)
                return (start_pos, accepted) if ok and accepted is not None else (start_pos,)
            path = self.find_path(start_pos, resolved)
            return path if path is not None else self._versioned_mask_path(start_pos, resolved)

        # 非 mask（手绘 authored_bounds 或传统 Detour 网格）：在起点多边形连通域内无截断求精确欧氏最近点。
        start_domain = self._poly_domains[start_key]
        if start_domain == 0:
            return None

        direct_dest = self._nearest(target)
        if direct_dest is not None and self._poly_domains[direct_dest[0]] == start_domain:
            dest_pos = direct_dest[1]
            if math.dist(start_pos, dest_pos) <= 0.05:
                return (start_pos,)
            direct = self.find_path(start_pos, dest_pos)
            if direct is not None:
                repaired = self._repair_corner_grazes(direct)
                if repaired is not None:
                    return repaired

        target_pt = (target[0], target[1], self.authored_bounds.ground_y) if self.authored_bounds is not None else target
        candidates: list[tuple[float, float, Point, Point]] = []
        bounds_limit = self.authored_bounds
        for key, poly in enumerate(self._polygons):
            if self._poly_domains[key] != start_domain:
                continue
            closest = _closest(poly, target_pt)
            if bounds_limit is not None and (
                not bounds_limit.contains(closest[1], closest[0])
                or abs(closest[2] - bounds_limit.ground_y) > 0.02
            ):
                continue
            if bounds_limit is not None:
                dx, dy = closest[0] - target_pt[0], closest[1] - target_pt[1]
                dist_sq = dx * dx + dy * dy
                sx, sy = closest[0] - start_pos[0], closest[1] - start_pos[1]
                start_dist_sq = sx * sx + sy * sy
            else:
                dist_sq = sum((a - b) ** 2 for a, b in zip(closest, target_pt))
                start_dist_sq = sum((a - b) ** 2 for a, b in zip(closest, start_pos))
            candidates.append((dist_sq, start_dist_sq, closest, poly.center))

        candidates.sort(key=lambda item: (round(item[0], 6), item[1]))
        for _, _, closest, centroid in candidates[:8]:
            dx = centroid[0] - closest[0]
            dy = centroid[1] - closest[1]
            dz = centroid[2] - closest[2]
            length = math.sqrt(dx * dx + dy * dy + dz * dz)
            probes: list[Point] = [closest]
            for inset in (0.02, 0.05, 0.1, 0.2):
                if length > inset:
                    ratio = inset / length
                    probes.append((closest[0] + dx * ratio, closest[1] + dy * ratio, closest[2] + dz * ratio))
            probes.append(centroid)
            for probe in probes:
                if bounds_limit is not None:
                    probe = (probe[0], probe[1], bounds_limit.ground_y)
                snapped = self.snap(probe)
                if snapped is None:
                    continue
                if math.dist(start_pos, snapped) <= 0.05:
                    return (start_pos,)
                path = self.find_path(start_pos, snapped)
                if path is not None:
                    repaired = self._repair_corner_grazes(path)
                    if repaired is not None:
                        return repaired
        return None

    def _find_nearest_reachable_mask_cell(self, domains: tuple[int, ...], start_domain: int,
                                          start_pos: Point, target: Point) -> tuple[int, int] | None:
        mask = self.mask
        assert mask is not None
        cols, rows = mask.columns, mask.rows
        tx, tz = target[1], target[0]
        seed_col = max(0, min(cols - 1, math.floor((tx - mask.min_x) / mask.cell_size)))
        seed_row = max(0, min(rows - 1, rows - 1 - math.floor((tz - mask.min_z) / mask.cell_size)))
        max_radius = max(seed_col, cols - 1 - seed_col, seed_row, rows - 1 - seed_row)
        outside_x = (mask.effective_x - tx if tx < mask.effective_x
                     else tx - (mask.effective_x + mask.effective_width) if tx > mask.effective_x + mask.effective_width
                     else 0.0)
        outside_z = (mask.effective_z - tz if tz < mask.effective_z
                     else tz - (mask.effective_z + mask.effective_height) if tz > mask.effective_z + mask.effective_height
                     else 0.0)

        best_cell: tuple[int, int] | None = None
        best_dist_sq = math.inf
        best_start_dist_sq = math.inf

        def evaluate(col: int, row: int) -> None:
            nonlocal best_cell, best_dist_sq, best_start_dist_sq
            if domains[row * cols + col] != start_domain:
                return
            bounds = mask.cell_bounds(col, row)
            if bounds is None:
                return
            x0, x1, z0, z1 = bounds
            cx, cz = (x0 + x1) * 0.5, (z0 + z1) * 0.5
            dist_sq = (cx - tx) ** 2 + (cz - tz) ** 2
            start_dist_sq = (cx - start_pos[1]) ** 2 + (cz - start_pos[0]) ** 2
            if (best_cell is None or dist_sq < best_dist_sq - 1e-6
                    or (abs(dist_sq - best_dist_sq) <= 1e-6 and start_dist_sq < best_start_dist_sq)):
                best_cell = (col, row)
                best_dist_sq = dist_sq
                best_start_dist_sq = start_dist_sq

        for r in range(max_radius + 1):
            if best_cell is not None and r > 0:
                min_vert_x = math.inf
                if seed_col + r < cols:
                    min_vert_x = min(min_vert_x, max(0.0, mask.min_x + (seed_col + r) * mask.cell_size - tx))
                if seed_col - r >= 0:
                    min_vert_x = min(min_vert_x, max(0.0, tx - (mask.min_x + (seed_col - r + 1) * mask.cell_size)))

                min_horiz_z = math.inf
                if seed_row + r < rows:
                    min_horiz_z = min(min_horiz_z, max(0.0, tz - (mask.min_z + (rows - (seed_row + r)) * mask.cell_size)))
                if seed_row - r >= 0:
                    min_horiz_z = min(min_horiz_z, max(0.0, mask.min_z + (rows - 1 - (seed_row - r)) * mask.cell_size - tz))

                vert_min_sq = math.inf if math.isinf(min_vert_x) else min_vert_x ** 2 + outside_z ** 2
                horiz_min_sq = math.inf if math.isinf(min_horiz_z) else outside_x ** 2 + min_horiz_z ** 2
                if min(vert_min_sq, horiz_min_sq) > best_dist_sq + 1e-6:
                    break

            if r == 0:
                evaluate(seed_col, seed_row)
                continue

            min_col, max_col = max(0, seed_col - r), min(cols - 1, seed_col + r)
            min_row, max_row = max(0, seed_row - r + 1), min(rows - 1, seed_row + r - 1)
            if seed_row - r >= 0:
                for c in range(min_col, max_col + 1):
                    evaluate(c, seed_row - r)
            if seed_row + r < rows:
                for c in range(min_col, max_col + 1):
                    evaluate(c, seed_row + r)
            if seed_col - r >= 0:
                for rw in range(min_row, max_row + 1):
                    evaluate(seed_col - r, rw)
            if seed_col + r < cols:
                for rw in range(min_row, max_row + 1):
                    evaluate(seed_col + r, rw)
        return best_cell


def load_navigation(tables) -> dict[int, NavigationMesh]:
    """Share packaged meshes, verify versioned contracts, and probe scene spawns."""
    root = files("xuanming.data").joinpath("nav")
    cache = {}
    result = {}
    for row in tables["BaseScene"].rows():
        if not row.nav_bin_file:
            continue
        path = PurePosixPath(row.nav_bin_file.replace("\\", "/"))
        contract = navigation_contract(row.nav_bin_file)
        if (len(path.parts) < 3 or path.parts[:2] != ("data", "scene_nav_bin")
                or path.suffix != ".bin" or any(part in (".", "..") for part in path.parts)):
            logger.warning("跳过不支持的导航文件位置 scene_config_id=%s", row.id)
            continue
        if contract == "legacy" and len(path.parts) != 3:
            logger.warning("旧导航文件路径必须位于导航根目录 scene_config_id=%s", row.id)
            continue
        relative = path.parts[2:]
        cache_key = "/".join(relative)
        if cache_key not in cache:
            try:
                payload = root.joinpath(*relative).read_bytes()
                mask = None
                bounds = None
                versioned = contract == "versioned_mask"
                if contract in {"exact_mask", "versioned_mask", "authored_flat"}:
                    parent = root.joinpath(*relative[:-1])
                    if contract == "authored_flat" and parent.joinpath(path.name + ".mask").is_file():
                        raise ValueError("authored navigation has a residual mask")
                    companion = parent.joinpath(path.name + (".authored" if contract == "authored_flat" else ".mask"))
                    companion_payload = companion.read_bytes()
                    checksum_fields = parent.joinpath(path.name + ".sha256").read_text("ascii").split()
                    if (len(checksum_fields) != 2
                            or any(re.fullmatch(r"[0-9a-f]{64}", item) is None for item in checksum_fields)
                            or not 0 < len(payload) <= 64 * 1024 * 1024
                            or not 0 < len(companion_payload) <= 64 * 1024 * 1024
                            or hashlib.sha256(payload).hexdigest() != checksum_fields[0]
                            or hashlib.sha256(companion_payload).hexdigest() != checksum_fields[1]):
                        raise ValueError("navigation checksums do not match")
                    if contract == "authored_flat":
                        bounds = AuthoredNavBounds.from_bytes(companion_payload)
                    else:
                        mask = NavMask.from_bytes(companion_payload)
                mesh = NavigationMesh.from_bytes(payload, mask=mask, versioned_mask=versioned,
                                                 authored_bounds=bounds)
                mesh.verify_mask_geometry()
                cache[cache_key] = mesh
            except (OSError, ValueError):
                logger.warning("场景导航文件加载失败 file=%s", path.as_posix(), exc_info=True)
                cache[cache_key] = None
        mesh = cache[cache_key]
        spawn = row.spawn_x, row.spawn_y, row.spawn_z
        if not any(spawn) or not all(math.isfinite(v) for v in spawn):
            spawn = DEFAULT_SPAWN
        if mesh is not None:
            if mesh.snap(spawn) is not None:
                result[row.id] = mesh
            else:
                logger.warning("场景出生点不在导航网格 scene_config_id=%s", row.id)
    return result
