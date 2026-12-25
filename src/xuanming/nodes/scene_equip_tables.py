"""装备相关配表的启动校验，对照 C++ ``PlayerEquipSystem::ValidateTables``。

这里查的都是导表器查不出来的错：子消息列里的引用、指向非主键的引用、几张表合起来才看得出的矛盾。
带着这种表起服，轻则属性悄悄不生效，重则把装备当材料扣掉，所以有一条就不启动。同一个原因只报一次。
"""

from collections import defaultdict

from ..data.asset_ledger import INT64_MAX
from .scene_player import _accepted_attribute

_PERMYRIAD_BASE = 10_000
_EFFECT_PRIMARY_POINT, _EFFECT_COMBAT = 1, 5
_COMBAT_STATS = range(1, 16)
_EQUIP_PROFILES = range(4)
_MAX_GEM_SOCKETS = 8


def equipment_table_problems(assets) -> list[str]:
    tables = assets.tables
    return [
        *_attribute_problems(tables),
        *_affix_problems(tables),
        *_item_problems(tables),
        *_enhance_problems(assets),
        *_gem_problems(tables),
        *_socket_problems(tables),
    ]


def _attribute_problems(tables):
    rejected_combat_rows, shown_stats = 0, set()
    for row in tables["EquipAttribute"].rows():
        where = f"EquipAttribute id={row.id} effect={row.effect} effect_param={row.effect_param}"
        if _accepted_attribute(tables, row.id) is None:
            rejected_combat_rows += row.effect == _EFFECT_COMBAT
            yield f"{where} is rejected by the effect rules"
        elif row.effect == _EFFECT_COMBAT:
            shown_stats.add(row.effect_param)
        elif row.effect == _EFFECT_PRIMARY_POINT and not _is_player_dimension(tables, row.effect_param):
            yield f"{where} is not a dimension of the character attribute pool"
    # 被拒的战斗属性行本来就该是某一项的显示行，已经报过，各抵掉一项缺口。
    missing = [stat for stat in _COMBAT_STATS if stat not in shown_stats]
    for stat in missing[rejected_combat_rows:]:
        yield f"battle attribute {stat} has no display row in EquipAttribute"
    for row in tables["EquipAttributeCap"].rows():
        if not 1 <= row.min_value <= row.cap:
            yield f"EquipAttributeCap id={row.id} needs 1 <= min_value <= cap: min_value={row.min_value} cap={row.cap}"


def _is_player_dimension(tables, dimension_id: int) -> bool:
    dimension = tables["AttributeDimension"].get(dimension_id)
    pool = tables["AttributePool"].get(dimension.pool_id) if dimension is not None else None
    return pool is not None and pool.owner_type == 0


def _affix_problems(tables):
    for row in tables["EquipAffixPool"].rows():
        where = f"EquipAffixPool id={row.id} attr_id={row.attr_id}"
        if tables["EquipAttribute"].get(row.attr_id) is None:
            yield f"{where} is absent from EquipAttribute"
        elif not tables["EquipAttributeCap"].find_all(row.attr_id, field="attr_id"):
            yield f"{where} has no cap tier in EquipAttributeCap"
        if not row.weight:
            yield f"{where} has zero weight"
    for row in tables["EquipAffixRule"].rows():
        if row.blue_min > row.blue_max:
            yield f"EquipAffixRule id={row.id} has blue_min={row.blue_min} above blue_max={row.blue_max}"
        if max(row.pink_rate, row.yellow_rate) > _PERMYRIAD_BASE:
            yield f"EquipAffixRule id={row.id} has a rate above {_PERMYRIAD_BASE}"


def _item_problems(tables):
    for row in tables["Item"].rows():
        if not row.equip_kind:
            continue
        where = f"Item id={row.id}"
        if row.max_stack_size != 1:
            yield f"{where} is equipment but max_stack_size={row.max_stack_size}"
        if row.equip_profile not in _EQUIP_PROFILES or row.equip_profile and (row.affix_pool or row.affix_rule):
            yield f"{where} has an unknown profile or random affixes on a fixed-affix profile: profile={row.equip_profile}"
        if row.affix_pool and not tables["EquipAffixPool"].find_all(row.affix_pool, field="pool_id"):
            yield f"{where} affix_pool={row.affix_pool} has no rows in EquipAffixPool"
        if row.affix_rule and tables["EquipAffixRule"].get(row.affix_rule) is None:
            yield f"{where} affix_rule={row.affix_rule} is absent from EquipAffixRule"
        for base in row.base_attr:
            if tables["EquipAttribute"].get(base.base_attr_id) is None:
                yield f"{where} base_attr_id={base.base_attr_id} is absent from EquipAttribute"


def _enhance_problems(assets):
    for row in assets.tables["EquipEnhance"].rows():
        where = f"EquipEnhance id={row.id}"
        # 旧档没填 level 时以行 id 为等级；新档必须填 level。
        level = row.level if row.profile_id or row.level else row.id
        if not 1 <= level <= assets._max_enhance_level(row.profile_id):
            yield f"{where} level={level} is outside the levels contiguous from 1"
        elif level > 1:
            previous = assets._enhance_row(row.profile_id, level - 1)
            if previous is not None and row.bonus_permyriad < previous.bonus_permyriad:
                yield f"{where} bonus_permyriad={row.bonus_permyriad} is below the previous level's {previous.bonus_permyriad}"
        if row.profile_id and not assets._enhance_row_available(row):
            yield f"{where} breaks the enhancement contract of profile={row.profile_id} level={level}"
        if not row.profile_id and row.pity_limit and row.success_rate >= _PERMYRIAD_BASE:
            yield f"{where} sets pity_limit={row.pity_limit} on a guaranteed row"
        if not 1 <= row.success_rate <= _PERMYRIAD_BASE:
            yield f"{where} success_rate={row.success_rate} is not in 1..{_PERMYRIAD_BASE}"
        if row.cost_gold > INT64_MAX:
            yield f"{where} cost_gold={row.cost_gold} exceeds INT64_MAX"
        yield from _material_problems(assets.tables, where, "material", row.material_id, row.material_count)
        yield from _material_problems(
            assets.tables, where, "extra_material", row.extra_material_id, row.extra_material_count,
        )
        if row.extra_material_id and row.extra_material_id == row.material_id:
            yield f"{where} uses item {row.material_id} as both materials"


def _material_problems(tables, where: str, name: str, item_id: int, count: int):
    if item_id:
        yield from _consumable_problems(tables, f"{where} {name}_id={item_id}", item_id)
    if bool(item_id) != bool(count):
        yield f"{where} must set {name}_id and {name}_count together: id={item_id} count={count}"


def _consumable_problems(tables, where: str, item_id: int):
    """按物品 id 扣发的东西不能是装备（会毁掉那件实例），也不能是战斗道具（战斗结算也在扣它）。"""
    item = tables["Item"].get(item_id)
    if item is None:
        yield f"{where} is absent from Item"
        return
    if item.equip_kind:
        yield f"{where} is equipment"
    if item.battle_usable:
        yield f"{where} is a battle item"


def _gem_problems(tables):
    for row in tables["EquipGem"].rows():
        where = f"EquipGem id={row.id}"
        yield from _consumable_problems(tables, where, row.id)
        if not row.gem_type:
            yield f"{where} has gem_type=0 and fits no socket"
        if tables["EquipAttribute"].get(row.attr_id) is None:
            yield f"{where} attr_id={row.attr_id} is absent from EquipAttribute"
        if not row.value:
            yield f"{where} has value=0 and no effect"


def _socket_problems(tables):
    sockets_by_kind = defaultdict(list)
    for row in tables["EquipGemSocket"].rows():
        if row.equip_kind:
            sockets_by_kind[row.equip_kind].append(row.socket)
        else:
            yield f"EquipGemSocket id={row.id} has equip_kind=0 and belongs to no equipment"
        if row.socket >= _MAX_GEM_SOCKETS:
            yield f"EquipGemSocket id={row.id} socket={row.socket} is not below {_MAX_GEM_SOCKETS}"
    for equip_kind, sockets in sockets_by_kind.items():
        in_range = {socket for socket in sockets if socket < _MAX_GEM_SOCKETS}
        if len(set(sockets)) != len(sockets):
            yield f"EquipGemSocket equip_kind={equip_kind} has duplicated sockets"
        # 越界的孔位已经逐行报过，各抵掉一个缺号；缺号还多，才是真的不连续。
        gaps = max(in_range) + 1 - len(in_range) if in_range else 0
        if gaps > sum(socket >= _MAX_GEM_SOCKETS for socket in sockets):
            yield f"EquipGemSocket equip_kind={equip_kind} sockets are not contiguous from 0"
