import pytest

from xuanming.transport.client_endpoint import ClientEndpointSettings, websocket_url


def test_configured_default_and_explicit_none():
    configured = ("toml.example.com", 30080)
    ignored = {"CLIENT_ENDPOINT_HOST": "unused host", "CLIENT_ENDPOINT_PORT": "-1"}
    assert ClientEndpointSettings.from_env(ignored).resolve(configured=configured) == configured
    assert ClientEndpointSettings.from_env(ignored | {"CLIENT_ENDPOINT_SOURCE": "none"}).resolve(
        configured=configured,
    ) is None


def test_the_websocket_address_goes_through_the_edge_to_this_node():
    assert websocket_url({}, "10.244.0.5", 8616) == websocket_url({"CLIENT_WS_BASE_URL": ""}, "gate", 8616) == ""
    for base in ("wss://play.example.com/ws", "wss://play.example.com/ws//"):
        assert websocket_url({"CLIENT_WS_BASE_URL": base}, "10.244.0.5", 8616) == "wss://play.example.com/ws/10.244.0.5/8616"
    assert websocket_url({"CLIENT_WS_BASE_URL": "ws://127.0.0.1:8443"}, "127.0.0.1", 1) == "ws://127.0.0.1:8443/127.0.0.1/1"


@pytest.mark.parametrize("base", [
    "https://play.example.com", "wss://", "wss:///ws", "wss://play.example.com/?a=1", "wss://play.example.com/#a",
    "wss://play example.com", "wss://$(WS_HOST)/ws", "wss://{host}/ws", " wss://play.example.com", "wss://play.example.com\n",
])
def test_a_broken_websocket_base_keeps_the_node_from_starting(base):
    with pytest.raises(ValueError, match="CLIENT_WS_BASE_URL"):
        websocket_url({"CLIENT_WS_BASE_URL": base}, "10.244.0.5", 8616)


def test_the_edge_only_forwards_to_ipv4_addresses():
    with pytest.raises(ValueError, match="IPv4"):
        websocket_url({"CLIENT_WS_BASE_URL": "wss://play.example.com"}, "gate-0.gate-headless", 8616)


def test_static_advertised_endpoint_and_agones_override():
    settings = ClientEndpointSettings.from_env({
        "CLIENT_ENDPOINT_SOURCE": "static", "CLIENT_ENDPOINT_HOST": "gate-1.example.com",
        "CLIENT_ENDPOINT_PORT": "0030800", "CLIENT_ENDPOINT_REQUIRED": "1",
    })
    assert settings.required
    assert settings.resolve(configured=("127.0.0.1", 8610)) == ("gate-1.example.com", 30800)
    settings = ClientEndpointSettings.from_env({"CLIENT_ENDPOINT_SOURCE": "agones"})
    assert settings.resolve(agones=("192.0.2.40", 30000)) == ("192.0.2.40", 30000)
    settings = ClientEndpointSettings.from_env({
        "CLIENT_ENDPOINT_SOURCE": "agones", "CLIENT_ENDPOINT_HOST": "127.0.0.1",
    })
    assert settings.resolve(agones=("192.0.2.40", 30000)) == ("127.0.0.1", 30000)
    with pytest.raises(ValueError, match="assigned client address"):
        settings.resolve(agones=("", 30000))


@pytest.mark.parametrize("env,setting", [
    ({"CLIENT_ENDPOINT_SOURCE": "STATIC"}, "SOURCE"),
    ({"CLIENT_ENDPOINT_REQUIRED": "true"}, "REQUIRED"),
    ({"CLIENT_ENDPOINT_SOURCE": "none", "CLIENT_ENDPOINT_REQUIRED": "1"}, "REQUIRED"),
    ({"CLIENT_ENDPOINT_REQUIRED": "1"}, "REQUIRED"),
    ({"CLIENT_ENDPOINT_SOURCE": "static"}, "HOST"),
    ({"CLIENT_ENDPOINT_SOURCE": "agones", "CLIENT_ENDPOINT_HOST": "https://host"}, "HOST"),
    ({"CLIENT_ENDPOINT_SOURCE": "agones", "CLIENT_ENDPOINT_HOST": "host:123"}, "HOST"),
    ({"CLIENT_ENDPOINT_SOURCE": "agones", "CLIENT_ENDPOINT_HOST": "$(POD_HOST)"}, "HOST"),
    ({"CLIENT_ENDPOINT_SOURCE": "agones", "CLIENT_ENDPOINT_PORT": "80"}, "PORT"),
    ({"CLIENT_ENDPOINT_SOURCE": "static", "CLIENT_ENDPOINT_HOST": "host", "CLIENT_ENDPOINT_PORT": "65536"}, "PORT"),
    ({"CLIENT_ENDPOINT_SOURCE": "static", "CLIENT_ENDPOINT_HOST": "host", "CLIENT_ENDPOINT_PORT": " 80"}, "PORT"),
    ({"CLIENT_ENDPOINT_SOURCE": "static", "CLIENT_ENDPOINT_HOST": "host", "CLIENT_ENDPOINT_PORT": "＋80"}, "PORT"),
])
def test_invalid_native_environment_fails_closed(env, setting):
    with pytest.raises(ValueError, match=f"CLIENT_ENDPOINT_{setting}"):
        ClientEndpointSettings.from_env(env)
