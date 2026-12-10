"""Who turns a source's message into the target's points and writes them, in the in-process matrix.

``DirectWriter`` does it itself: ``lookup_scored`` hinted with the fields the message carries, the chain executed,
``set_multiple_points`` on the target interface. ``AdapterWriter`` hands the message to a ResourceBridgeAgent
(VOLTTRON stubbed; its RPCs reach the in-process service and the interfaces, its pubsub is the LocalBus) configured
with one bridge per path.

``write`` returns ``(path, detail, report_topic)``: the chain's format path, a line describing what was written, and
the Resource Bridge report topic the write was seen on (None for the direct writer).
"""
from unittest import mock

from icm.transforms.parser import TransformParser

from .naming import CLIENT_FORMAT, DEVICES, RTC_UAI, SERVED_FORMAT, bridge_name, openfmb_alias, roles, uai
from .stimulus import RTC_CONTROL_TOPIC, RTC_STATUS_TOPIC


def leaves(value, prefix=()):
    """Dotted leaf paths of a message (list indices as digits), the field hint for the chain scorer."""
    if isinstance(value, dict):
        for k, v in value.items():
            yield from leaves(v, prefix + (str(k),))
    elif isinstance(value, list):
        for i, v in enumerate(value):
            yield from leaves(v, prefix + (str(i),))
    else:
        yield '.'.join(prefix)


def summary(out, n=6):
    keys = sorted(out) if isinstance(out, dict) else []
    return f'{len(keys)} fields out {keys[:n]}{"..." if len(keys) > n else ""}'


class DirectWriter:
    """The matrix does the writing itself: lookup_scored with the message's fields, execute, set_multiple_points."""
    name = 'direct'

    def __init__(self, service, parties, bus):
        self.service, self.registry, self.parties, self.bus = service, service.transform_registry, parties, bus

    def chain(self, src_fmt, dst_fmt, message, parameters=None):
        chain, retention, path = self.registry.lookup_scored(src_fmt, dst_fmt, fields=list(leaves(message)))
        parser = TransformParser(context=parameters or {'mrid': 'matrix', 'name': 'DER 1'})
        return parser.build_transform_from_schema(chain).execute(message), retention, path

    def write_direct(self, message, src_fmt, dst, prefix):
        """Transform ``message`` for the device at ``prefix`` (a party's client or served device) and write it."""
        dst_fmt = SERVED_FORMAT[dst] if prefix.endswith('/served') else CLIENT_FORMAT[dst]
        out, retention, path = self.chain(src_fmt, dst_fmt, message)
        party = self.parties[dst]
        r, e, n = party.write(party.interface(prefix), prefix, out)
        return path, f'retention {retention:.2f}, {summary(out)}, {len(r)}/{n} written' + (f', errors {list(e.items())[:2]}' if e else ''), None

    def write(self, message, src_fmt, dst, prefix, *, kind=None, src=None):
        return self.write_direct(message, src_fmt, dst, prefix)

    def driver_rpc(self, path, items):
        """platform.driver.set_multiple_points for the agents: the interface behind the device topic writes."""
        party = next(p for p in self.parties.values() if path in (p.client_prefix, p.served_prefix))
        iface = party.interface(path)
        known = [(f'{path}/{k}', v) for k, v in items if f'{path}/{k}' in iface.point_map]
        errors = {f'{path}/{k}': 'no such point on this device' for k, _ in items if f'{path}/{k}' not in iface.point_map}
        if known:
            _, e = iface.set_multiple_points(known)
            errors.update(e)
        return errors


def matrix_bridges(openfmb_mode: str, rtc: bool) -> list[dict]:
    """The Resource Bridge's bridges: one per device-to-device path, plus (``bus`` mode) a bridge between each device
    and its OpenFMB reading and control topics, plus (``rtc``) the RTC agent's bus ends."""
    bridges = []
    for kind in ('telemetry', 'control'):
        for src in DEVICES:
            for dst in DEVICES:
                if src != dst:
                    src_role, dst_role = roles(kind, src, dst)
                    bridges.append({'name': bridge_name(kind, src, dst), 'source': uai(src, src_role), 'target': uai(dst, dst_role),
                                    'write_unchanged': True})     # every path orders the same values; changes alone would hide repeats
    if openfmb_mode == 'bus':
        for protocol in DEVICES:
            tel_src, tel_dst = roles('telemetry', protocol, 'OpenFMB')[0], roles('telemetry', 'OpenFMB', protocol)[1]
            ctl_src, ctl_dst = roles('control', protocol, 'OpenFMB')[0], roles('control', 'OpenFMB', protocol)[1]
            bridges += [
                {'name': bridge_name('telemetry', protocol, 'OpenFMB'), 'source': uai(protocol, tel_src),
                 'target': {'uai': openfmb_alias(protocol, tel_src, 'reading'), 'bus': True}},
                {'name': bridge_name('telemetry', 'OpenFMB', protocol), 'source': {'uai': openfmb_alias(protocol, tel_dst, 'reading'), 'bus': True},
                 'target': uai(protocol, tel_dst), 'write_unchanged': True},
                {'name': bridge_name('control', protocol, 'OpenFMB'), 'source': uai(protocol, ctl_src),
                 'target': {'uai': openfmb_alias(protocol, ctl_src, 'control'), 'bus': True}},
                {'name': bridge_name('control', 'OpenFMB', protocol), 'source': {'uai': openfmb_alias(protocol, ctl_dst, 'control'), 'bus': True},
                 'target': uai(protocol, ctl_dst), 'write_unchanged': True}]
    if rtc:
        # One control sub-topic per source: the agent applies a source's changes, not its re-assertions.
        def control_end(source):
            return {'uai': RTC_UAI, 'bus': True, 'topic': f'{RTC_CONTROL_TOPIC}/{source}'}
        status_end = {'uai': RTC_UAI, 'bus': True, 'topic': RTC_STATUS_TOPIC}
        for protocol in DEVICES:        # every path orders the same values: carry repeats, as for the device bridges
            bridges += [
                {'name': bridge_name('control', protocol, 'RTC'), 'source': uai(protocol, roles('control', protocol, 'RTC')[0]),
                 'target': control_end(protocol), 'write_unchanged': True},
                {'name': bridge_name('telemetry', 'RTC', protocol), 'source': status_end,
                 'target': uai(protocol, roles('telemetry', 'RTC', protocol)[1]), 'write_unchanged': True}]
        bridges += [
            {'name': bridge_name('control', 'OpenFMB', 'RTC'), 'source': {'uai': openfmb_alias('RTC', 'rtc', 'control'), 'bus': True},
             'target': control_end('OpenFMB'), 'write_unchanged': True},
            {'name': bridge_name('telemetry', 'RTC', 'OpenFMB'), 'source': status_end,
             'target': {'uai': openfmb_alias('RTC', 'rtc', 'reading'), 'bus': True}, 'write_unchanged': True}]
    return bridges


class AdapterWriter(DirectWriter):
    """A ResourceBridgeAgent does the writing, one bridge per path (see :func:`matrix_bridges`)."""
    name = 'resource_bridge'

    def __init__(self, service, parties, bus, openfmb_mode='harness', rtc=False):
        super().__init__(service, parties, bus)
        from resource_bridge import agent as adapter_module
        from resource_bridge.agent import ResourceBridgeAgent
        with mock.patch.object(adapter_module.Agent, '__init__', return_value=None):
            self.agent = ResourceBridgeAgent.__new__(ResourceBridgeAgent)
            self.agent.vip, self.agent.core = mock.MagicMock(), mock.MagicMock()
            self.agent.core.connected = False
            self.agent.core.identity = 'platform.resource_bridge'
            self.agent.core.spawn.side_effect = lambda fn, *args: fn(*args)
            ResourceBridgeAgent.__init__(self.agent, config_path=None)
        self.agent.vip.rpc.call.side_effect = self.rpc
        self.agent.vip.pubsub.subscribe.side_effect = bus.subscribe
        self.agent.vip.pubsub.unsubscribe.side_effect = bus.unsubscribe
        self.agent.vip.pubsub.publish.side_effect = bus.publish
        bridges = matrix_bridges(openfmb_mode, rtc)
        self.agent.configure_main(None, 'NEW', {'bridges': bridges})
        assert len(self.agent.bridges) == len(bridges), f'resource bridge bridges: {self.agent.list_bridges()}'

    def rpc(self, peer, method, *args, **kwargs):
        reply = mock.Mock()
        if peer == 'platform.presentation':
            reply.get.return_value = getattr(self.service, method)(*args, **kwargs)
        elif peer == 'platform.driver' and method == 'set_multiple_points':
            reply.get.return_value = self.driver_rpc(*args)
        else:
            raise AssertionError(f'unexpected RPC {peer}.{method}')
        return reply

    def write(self, message, src_fmt, dst, prefix, *, kind=None, src=None):
        if kind is None:
            return self.write_direct(message, src_fmt, dst, prefix)
        bridge = self.agent.bridges[bridge_name(kind, src, dst)]
        before = len(self.bus.published)
        result = self.agent.relay(bridge, bridge.source.topics[0], [message, {}])
        if result is None:
            return '?', 'the adapter wrote nothing (no change, an echo, or an empty chain output)', None
        topic, report = [(t, m) for t, h, m in self.bus.published[before:] if t.startswith('resource_bridge/')][-1]
        return report['path'], (f'retention {report["retention"]:.2f}, {len(result.written)}/{len(result.written) + len(result.errors)} written'
                                + (f', errors {list(result.errors.items())[:2]}' if result.errors else '') + f' [{topic}]'), topic
