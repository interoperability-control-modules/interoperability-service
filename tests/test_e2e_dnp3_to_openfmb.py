"""End-to-end telemetry from an IEEE 1815.2 outstation to an OpenFMB ESSReadingProfile on an MQTT topic.

A dnp3py outstation (``dnp3_outstation_sim.py``, its own process) -> the DNP3 driver interface through the real DNP3
protocol proxy -> the driver's [values, meta] message -> a Resource Bridge whose chain this service resolves
(fake_dnp3_der -> 1815.2.inputs -> 61850 -> openfmb.ess -> openfmb.ess.reading) -> the profile on the local OpenFMB
topic -> the message bus adapter relaying it as protobuf -> the MQTT proxy's publish. Everything is the shipped code
except the broker and the VOLTTRON bus: the bridge is handed the message the driver would publish, the adapter's
subscription callback is invoked with what the bridge published, and the MQTT proxy's paho client is a mock whose
publish() call is inspected. Each stage is a module-scoped fixture; the tests check one stage each, in order.

Needs the modular driver stack, the DNP3 proxy, dnp3py, the Resource Bridge, the bus adapter and protobuf importable,
so it is skipped in a service-only environment.
"""
import json
import subprocess
import sys
import time
from importlib import resources
from pathlib import Path
from types import SimpleNamespace
from unittest import mock
from uuid import uuid4

import pytest

for module in ('volttron.driver.interfaces.dnp3.dnp3', 'protocol_proxy.protocol.dnp3', 'protocol_proxy.protocol.mqtt',
               'dnp3.outstation', 'bus_adapter.agent', 'resource_bridge.agent', 'google.protobuf', 'volttrontesting.waiting'):
    pytest.importorskip(module)

import gevent                                                                               # noqa: E402
from volttrontesting.waiting import free_port, port_open, wait_for                          # noqa: E402

from volttron.driver.base.config import RemoteConfig                                        # noqa: E402
from volttron.driver.interfaces.dnp3.config import Dnp3PointConfig                          # noqa: E402
from volttron.driver.interfaces.dnp3.dnp3 import Dnp3                                       # noqa: E402

import presentation_service.agent as service_module                                             # noqa: E402
from bus_adapter import agent as adapter_module                                             # noqa: E402
from bus_adapter.agent import MessageBusAdapter                                             # noqa: E402
from bus_adapter.config import MessageBusAdapterConfig                                      # noqa: E402
from icm.resources.codecs.openfmb import message_class                                      # noqa: E402
from icm.resources.openfmb import bus as openfmb_bus                                        # noqa: E402
from presentation_service.testing.naming import DNP3_CASE, rows_of                              # noqa: E402
from protocol_proxy.ipc import SocketParams                                                 # noqa: E402
from protocol_proxy.manager.gevent import GeventProtocolProxyManager                        # noqa: E402
from protocol_proxy.protocol.mqtt import mqtt_proxy as mqtt_module                          # noqa: E402
from protocol_proxy.protocol.mqtt.mqtt_proxy import MQTTProxy                               # noqa: E402
from resource_bridge import agent as bridge_module                                          # noqa: E402
from resource_bridge.agent import ResourceBridgeAgent                                       # noqa: E402

OUTSTATION = Path(__file__).with_name('dnp3_outstation_sim.py')
DEVICE_TOPIC = 'devices/site1/feeder1/der'
# Raw outstation values (profile multiplier 1 for the system meter; AI_2 has multiplier 0.1).
METER = {'AI_536': 60, 'AI_537': 12500, 'AI_541': -300, 'AI_547': 2400, 'AI_549': 2410, 'AI_551': 2390, 'AI_554': 52, 'AI_2': 2110}


class DriverAgentStub:
    class core:
        spawn = staticmethod(gevent.spawn)

    def __init__(self):
        self.pushed = []

    def publish_push(self, result):
        self.pushed.append(result)


# ---- 1. the DNP3 driver interface, through the real proxy, polls the outstation --------------------------------------
@pytest.fixture(scope='module')
def outstation_port():
    port = free_port()
    sim = subprocess.Popen([sys.executable, str(OUTSTATION), str(port), str(DNP3_CASE / 'fake_dnp3_der.fake.csv'), json.dumps(METER)])
    try:
        assert wait_for(lambda: port_open('127.0.0.1', port, 0.2), 10, 0.1), 'outstation did not start'
        yield port
    finally:
        sim.terminate()
        sim.wait(10)


@pytest.fixture(scope='module')
def rows():
    return rows_of(DNP3_CASE / 'fake_dnp3_der.dnp3.csv')


@pytest.fixture(scope='module')
def dnp3(outstation_port, rows):
    Dnp3.default_config = {}
    device = json.loads((DNP3_CASE / 'fake_dnp3_der.dnp3.device.json').read_text())
    remote = {**device['remote_config'], 'outstation_ip': '127.0.0.1', 'port': outstation_port, 'response_timeout': 5, 'read_mode': 'class'}
    iface = Dnp3(RemoteConfig(**remote), driver_agent=DriverAgentStub())
    for row in rows:
        iface.insert_register(iface.create_register(Dnp3PointConfig(**row)), DEVICE_TOPIC)
    iface.finalize_setup(initial_setup=True)
    return iface                    # the plugin resets the proxy managers after the module


@pytest.fixture(scope='module')
def poll(dnp3):
    t0 = time.time()
    results, errors = dnp3.get_multiple_points(list(dnp3.point_map))
    return SimpleNamespace(results=results, errors=errors, seconds=time.time() - t0)


def test_proxy_launched_and_outstation_registered(dnp3):
    assert dnp3.proxy_peer is not None and dnp3.proxy_peer.socket_params is not None


def test_poll_returns_the_whole_1815_2_point_set(poll, rows):
    assert len(poll.results) == len(rows) and not poll.errors, \
        f'{len(poll.results)} values, {len(poll.errors)} errors, {poll.seconds:.2f}s {list(poll.errors.items())[:2]}'


def test_system_meter_values_read(poll):
    assert poll.results.get(f'{DEVICE_TOPIC}/AI_537') == 12500.0 and poll.results.get(f'{DEVICE_TOPIC}/AI_536') == 60.0


# ---- 2. the message the Platform Driver publishes on devices/.../all: [values, meta] keyed by point name ------------
@pytest.fixture(scope='module')
def driver_message(dnp3, poll):
    values = {topic.rsplit('/', 1)[-1]: value for topic, value in poll.results.items()}

    def ts_type(register):
        return 'boolean' if register.register_type == 'bit' or register.python_type is bool else \
               'integer' if register.python_type is int else 'float' if register.python_type is float else 'string'
    meta = {topic.rsplit('/', 1)[-1]: {'units': register.get_units(), 'type': ts_type(register), 'tz': 'UTC'}
            for topic, register in dnp3.point_map.items()}
    return [values, meta]


def test_driver_message_shaped_values_meta(driver_message):
    assert isinstance(driver_message[0], dict) and driver_message[1]['AI_537']['units'] == 'Watts'


# ---- 3. the interoperability service resolves the OpenFMB alias to the device and its chain ---------------------------
@pytest.fixture(scope='module')
def case():
    return json.loads((DNP3_CASE / 'presentation_config.json').read_text())


@pytest.fixture(scope='module')
def service(case):
    class FakeConfig:
        def set_default(self, *a):
            pass

        def subscribe(self, *a, **k):
            pass
    with mock.patch.object(service_module.Agent, '__init__', lambda self, **kw: setattr(self, 'vip', SimpleNamespace(config=FakeConfig()))):
        service = service_module.PresentationService()
    root = resources.files('presentation_service')
    service.configure_main(None, 'NEW', {'formats': {**service._load_bundled_formats(root.joinpath('formats')), **case['formats']},
                                         'transforms': service._load_bundled_definitions(root.joinpath('transforms')) + case['transforms'],
                                         'mappings': case['mappings']})
    return service


@pytest.fixture(scope='module')
def alias(case):
    return next(m for m in case['mappings'] if m['resource']['data_format'] == 'openfmb.ess.reading')


def service_rpc(service):
    def rpc(peer, method, *args, **kwargs):
        reply = mock.MagicMock()
        reply.get.return_value = getattr(service, method)(*args, **kwargs)
        return reply
    return rpc


def test_resolve_names_device_chain_parameters_and_codec(service, alias):
    resolved = service.resolve(tuple(alias['uai']))
    assert resolved.get('publication_topic') == f'{DEVICE_TOPIC}/all' and len(resolved.get('transform', [])) == 4 \
        and resolved.get('parameters') == alias['resource']['parameters'] \
        and resolved.get('codec') == {'encoding': 'protobuf', 'proto': 'essmodule.ESSReadingProfile'}, \
        str({k: resolved.get(k) for k in ('target_format', 'encoding', 'codec')})


# ---- 4. the Resource Bridge translates the device publication onto the OpenFMB topic of the local bus ----------------
@pytest.fixture(scope='module')
def local_topic(alias):
    return openfmb_bus.topic_of(tuple(alias['uai']))


@pytest.fixture(scope='module')
def bridged(service, case, alias, driver_message, local_topic):
    published = []
    with mock.patch.object(bridge_module.Agent, '__init__', return_value=None):
        agent = ResourceBridgeAgent.__new__(ResourceBridgeAgent)
        agent.vip, agent.core = mock.MagicMock(), mock.MagicMock()
        agent.core.connected = False
        agent.core.identity = 'platform.resource_bridge'
        agent.core.spawn.side_effect = lambda fn, *args: fn(*args)
        ResourceBridgeAgent.__init__(agent, config_path=None)
    agent.vip.rpc.call.side_effect = service_rpc(service)
    agent.vip.pubsub.publish.side_effect = lambda peer, topic, headers=None, message=None, **kw: published.append((topic, headers or {}, message))
    device_resource = next(m for m in case['mappings'] if m['resource']['data_format'] == 'fake_dnp3_der')
    agent.configure_main(None, 'NEW', {'bridges': [{'name': 'dnp3_to_openfmb', 'source': {'uai': device_resource['uai']},
                                                    'target': {'uai': alias['uai'], 'bus': True}}]})
    bridge = agent.bridges['dnp3_to_openfmb']
    listens_on = list(bridge.source.topics)
    agent.relay(bridge, bridge.source.topics[0], driver_message)
    return SimpleNamespace(listens_on=listens_on, published=published,
                           message=next(((h, m) for t, h, m in published if t == local_topic), None),
                           report=next((m for t, h, m in published if t == 'resource_bridge/dnp3_to_openfmb'), {}))


def test_bridge_listens_on_the_device_publication_topic(bridged):
    assert bridged.listens_on[0] == f'{DEVICE_TOPIC}/all', str(bridged.listens_on)


def test_bridge_published_the_reading_profile_on_the_local_openfmb_topic(bridged, local_topic):
    assert bridged.message is not None, local_topic


def test_bridge_report_names_the_path(bridged):
    assert bridged.report.get('path'), str(bridged.report.get('path'))


# ---- 4b. the message bus adapter, serving the OpenFMB topic to the remote, relays what the bridge published ----------
@pytest.fixture(scope='module')
def relayed(service, alias, bridged, local_topic):
    assert bridged.message is not None, 'the bridge published nothing to relay'
    with mock.patch.object(adapter_module.Agent, '__init__', return_value=None):
        adapter = MessageBusAdapter.__new__(MessageBusAdapter)
        adapter.vip, adapter.core = mock.MagicMock(), mock.MagicMock()
        adapter.core.identity = 'platform.bus_adapter'
        MessageBusAdapter.__init__(adapter)
    adapter.vip.rpc.call.side_effect = service_rpc(service)
    remote_topic = '/'.join(alias['uai'])
    adapter.config = MessageBusAdapterConfig(bus_type='mqtt', adapters=[{'name': 'site_broker', 'host': 'broker', 'local_subscriptions': [remote_topic]}])
    manager = mock.MagicMock(spec=GeventProtocolProxyManager)
    manager.send.return_value = True
    manager.proxy_class = mock.MagicMock(topic_delimiter=mock.Mock(return_value='/'))
    adapter.ppm = manager
    peer = mock.MagicMock(proxy_id=uuid4(), socket_params=SocketParams('127.0.0.1', 1))
    with mock.patch.object(adapter, '_get_peer', return_value=peer):
        adapter._start_remote(('mqtt', 'site_broker'))
    subscription = adapter.vip.pubsub.subscribe.call_args.kwargs
    subscription['callback']('pubsub', 'platform.resource_bridge', 'bus', local_topic, bridged.message[0], bridged.message[1])
    payload = manager.send.call_args.kwargs['message'].payload
    return SimpleNamespace(subscription=subscription, remote_topic=remote_topic, payload=payload, envelope=json.loads(payload))


def test_adapter_subscribed_to_the_local_openfmb_topic(relayed, local_topic):
    assert relayed.subscription.get('prefix') == local_topic, str(relayed.subscription.get('prefix'))


def test_publish_remote_carries_hex_protobuf_to_the_openfmb_topic(relayed):
    assert relayed.envelope.get('topic') == relayed.remote_topic and relayed.envelope.get('encoding') == 'hex', \
        str({k: relayed.envelope.get(k) for k in ('topic', 'encoding')})


# ---- 5. the MQTT proxy publishes the raw bytes; they decode as an ESSReadingProfile ----------------------------------
@pytest.fixture(scope='module')
def broker(relayed):
    manager_id, manager_token = uuid4(), uuid4()
    with mock.patch.object(mqtt_module.mqtt, 'Client') as client_class:
        client = client_class.return_value
        client.publish.return_value = SimpleNamespace(rc=mqtt_module.mqtt.MQTT_ERR_SUCCESS)
        proxy = MQTTProxy(proxy_id=uuid4(), token=uuid4(), proxy_name='test', manager_address='127.0.0.1', manager_port=1,
                          manager_id=manager_id, manager_token=manager_token, host='broker', port=1883)
    proxy.handle_publish_remote.__wrapped__(proxy, SimpleNamespace(sender_id=manager_id), relayed.payload)
    topic, payload = client.publish.call_args.args
    return SimpleNamespace(topic=topic, payload=payload)


@pytest.fixture(scope='module')
def profile(broker):
    return message_class('essmodule.ESSReadingProfile').FromString(bytes(broker.payload))


def test_mqtt_proxy_publishes_bytes_on_the_openfmb_topic(broker, relayed):
    assert broker.topic == relayed.remote_topic and isinstance(broker.payload, (bytes, bytearray)), f'{len(broker.payload)} bytes'


def test_reading_profile_carries_w_var_hz_from_the_system_meter(profile):
    mmxu = profile.essReading.readingMMXU
    assert (mmxu.W.net.cVal.mag, mmxu.VAr.net.cVal.mag, mmxu.Hz.mag) == (12500.0, -300.0, 60.0)


def test_reading_profile_carries_phase_voltages_and_current(profile):
    mmxu = profile.essReading.readingMMXU
    assert (mmxu.PhV.phsA.cVal.mag, mmxu.PhV.phsB.cVal.mag, mmxu.A.phsA.cVal.mag) == (2400.0, 2410.0, 52.0)


def test_reading_profile_header_and_equipment_identity(profile, alias):
    assert profile.ess.conductingEquipment.mRID == alias['resource']['parameters']['mrid']
    assert profile.ess.conductingEquipment.namedObject.name.value == 'DER 1'
    assert len(profile.readingMessageInfo.messageInfo.identifiedObject.mRID.value) == 36
    assert profile.readingMessageInfo.messageInfo.messageTimeStamp.seconds > 1_700_000_000
