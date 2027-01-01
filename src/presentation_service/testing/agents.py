"""The agent parties of the in-process matrix, VOLTTRON stubbed: the real-time control agent and the Message Bus
Adapter. Both share the matrix's LocalBus; their RPCs reach the in-process service and the Resource Bridge."""
from types import SimpleNamespace
from unittest import mock
from uuid import uuid4

from icm.resources.openfmb import bus as openfmb_bus
from protocol_proxy.ipc import SocketParams
from protocol_proxy.manager.gevent import GeventProtocolProxyManager

from .naming import DEVICES, RTC_IDENTITY, cee_app_path, julia_path, openfmb_alias, roles
from .stimulus import RTC_CAPACITY_KW, RTC_CONTROL_TOPIC, RTC_MODES_TOPIC, RTC_STATUS_TOPIC, rtc_modes


class RtcParty:
    """The real-time control agent in-process: its pubsub the LocalBus, its MESA modes in the CtrlEvalEngine through
    PyJulia (``CEE_APP_PATH``, ``JULIA``). A 10 kW fake storage follows a 4.321 kW setpoint; its Active Power Limit
    mode starts disabled at 100 % so that every control path can enable a 50 % limit."""
    IDENTITY = RTC_IDENTITY

    def __init__(self, bus):
        from rt_control import agent as rtc_module
        from rt_control.agent import RTControlAgent
        with mock.patch.object(rtc_module.Agent, '__init__', return_value=None), \
             mock.patch.object(rtc_module, 'load_config', return_value={}):
            self.agent = RTControlAgent.__new__(RTControlAgent)
            self.agent.vip, self.agent.core = mock.MagicMock(), mock.MagicMock()
            self.agent.core.identity = self.IDENTITY
            RTControlAgent.__init__(self.agent, config_path=None)
        self.agent.vip.pubsub.subscribe.side_effect = bus.subscribe
        self.agent.vip.pubsub.publish.side_effect = bus.publish
        self.agent.core.schedule.side_effect = lambda *a, **k: mock.Mock()      # the matrix ticks the loop itself
        self.agent.configure_main(None, 'NEW', {
            'ctrl_eval_engine_app_path': cee_app_path(), 'julia_path': julia_path(), 'mode_package': 'engine', 'resolution': 1.0,
            'ess': {'class_name': 'FakeESS', 'power_capacity_kw': RTC_CAPACITY_KW, 'energy_capacity_kwh': 2 * RTC_CAPACITY_KW},
            'controller': {}, 'hub_topic': RTC_CONTROL_TOPIC, 'status_topic': RTC_STATUS_TOPIC, 'modes_topic': RTC_MODES_TOPIC,
            'modes': rtc_modes()})
        self.agent.ess.states.soc = 50.0

    def tick(self):
        self.agent.loop()

    def reset(self):
        """Back to an unlimited, disabled limit so that the next control path has a change to make."""
        self.agent.apply_hub_values({'DWMX': {'LimW': 100.0, 'ModEna': False}})
        self.agent.reset_hub_memory()
        self.tick()

    def limit_view(self):
        params = self.agent.get_mode_parameters('limit')
        status = self.agent.get_status()
        return {'LimW': params.get('LimWMax'), 'ModEna': params.get('ModEna'), 'bound_hi_kw': status['bound_hi_kw'],
                'output_kw': status['output_kw']}


class BusAdapterHarness:
    """A MessageBusAdapter: its RPCs reach the service and the Resource Bridge, and its (mock) proxy manager hands
    PUBLISH_REMOTE envelopes to the MQTT proxy stand-in so the broker sees them. Call :meth:`stop` when done."""
    def __init__(self, service, writer, openfmb, bus, rtc=False):
        from bus_adapter import agent as bus_module
        from bus_adapter.agent import MessageBusAdapter
        from bus_adapter.config import MessageBusAdapterConfig
        self.openfmb, self.bus, self.writer = openfmb, bus, writer
        with mock.patch.object(bus_module.Agent, '__init__', return_value=None):
            self.agent = MessageBusAdapter.__new__(MessageBusAdapter)
            self.agent.vip, self.agent.core = mock.MagicMock(), mock.MagicMock()
            self.agent.core.connected = False
            self.agent.core.identity = 'platform.bus_adapter'
            MessageBusAdapter.__init__(self.agent)
        self.agent.config = MessageBusAdapterConfig(bus_type='mqtt', adapters=[{'name': 'site', 'host': 'broker'}])
        self.agent.vip.pubsub.subscribe.side_effect = bus.subscribe
        self.agent.vip.pubsub.publish.side_effect = bus.publish

        def rpc(peer, method, *args, **kwargs):
            reply = mock.Mock()
            if peer == 'platform.presentation':
                reply.get.return_value = getattr(service, method)(*args, **kwargs)
            elif peer == 'platform.resource_bridge':
                reply.get.return_value = getattr(writer.agent, method)(*args, **kwargs)
            else:
                raise AssertionError(f'unexpected RPC {peer}.{method}')
            return reply
        self.agent.vip.rpc.call.side_effect = rpc
        self.peer = SimpleNamespace(proxy_id=uuid4(), token=uuid4(), socket_params=SocketParams('127.0.0.1', 1), proxy_name="('mqtt', 'site')")
        self.manager = mock.MagicMock(spec=GeventProtocolProxyManager)
        self.manager.peers = {self.peer.proxy_id: self.peer}
        self.manager.proxy_class = mock.MagicMock(topic_delimiter=mock.Mock(return_value='/'))
        self.manager.send.side_effect = lambda remote=None, message=None: (openfmb.publish_envelope(message.payload), True)[1]
        self.agent.ppm = self.manager
        self.headers = SimpleNamespace(sender_id=self.peer.proxy_id, sender_token=self.peer.token)
        self._patch = mock.patch.object(GeventProtocolProxyManager, 'get_by_proxy_id', return_value=(self.manager, self.peer))
        self._patch.start()
        # The remote wants every device's reading and control profiles: served from local data.
        outbound = [openfmb_bus.topic_of(openfmb_alias(p, roles(k, p, 'OpenFMB')[0], 'reading' if k == 'telemetry' else 'control'))
                    for p in DEVICES for k in ('telemetry', 'control')]
        if rtc:
            outbound.append(openfmb_bus.topic_of(openfmb_alias('RTC', 'rtc', 'reading')))
        self.agent._subscribe_local(self.manager, self.peer, outbound)

    def inbound(self, raw_payload: bytes):
        """A PUBLISH_LOCAL from the proxy: what the bus adapter does with a message from the remote."""
        self.agent.handle_publish_local(self.manager, self.headers, raw_payload)

    def stop(self):
        self._patch.stop()
