from types import SimpleNamespace

import pytest

from xuanming.data import ConfigTables
from xuanming.nodes.scene import SceneNode
from xuanming.protocol import Protocol


@pytest.mark.parametrize("zone,config,frozen,expected", [
    (0, 0, False, 3024),
    (1, 0, False, 3024),
    (2, 999999, False, 3007),
    (2, 0, True, 3025),
    (2, 0, False, 3027),
])
def test_local_cross_zone_travel_returns_a_specific_rejection(zone, config, frozen, expected):
    protocol = Protocol()
    scene = SimpleNamespace(protocol=protocol, info=SimpleNamespace(zone_id=1), tables=ConfigTables(),
                            battle=SimpleNamespace(frozen=lambda player_id: frozen))
    request = protocol.message("TravelToZoneRequest", target_zone_id=zone, scene_config_id=config)
    reply = SceneNode.local_zone_travel(scene, None, SimpleNamespace(player_id=1), None, request)
    assert reply.error_message.id == expected


def test_private_scene_of_another_player_reads_as_missing():
    protocol = Protocol()
    private = SimpleNamespace(info=protocol.message("SceneInfoComp", scene_id=24, creators={7: True}), draining=False)
    scene = SimpleNamespace(protocol=protocol, worlds={24: private}, battle=None)
    request = protocol.message("EnterSceneC2SRequest", scene_info={"scene_id": 24})
    reply = SceneNode.local_scene_entry(scene, None, SimpleNamespace(player_id=1), None, request)
    assert reply.error_message.id == 3007
