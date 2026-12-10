"""End-to-end matrix in process: telemetry and control between every ordered pair of SunSpec, DNP3, IEEE 2030.5 and
OpenFMB (and the real-time control agent, optionally), through the real driver interfaces and proxies in both roles and
the interoperability service's chains.

The parties are in :mod:`interoperability.testing.parties`; OpenFMB is the MQTT proxy with paho mocked (no broker), the
protobuf codecs and the service's profile transforms. The service runs in-process on the bundled cases, with an OpenFMB
reading and control alias per device (``openfmb/<module>/<Profile>/<mRID>``).

For each path the message the source interface produced (a poll, or the pushes a served interface received) is turned
into the target's points and written through the target interface, then the value is checked at the external party:
the master reads the served unit, the served interface receives the master's write, the client interface receives the
server's control, the published protobuf decodes. Who does the transforming and writing is a
:class:`~interoperability.testing.paths.MatrixOptions` choice.

    with Matrix(work_dir, MatrixOptions(writer='resource_bridge')) as matrix:
        for path in matrix_paths():
            result = matrix.run_path(path)

The paths share state (a served device holds what the last path wrote), so they run one at a time in the order of
:func:`~interoperability.testing.paths.matrix_paths`; a subset may be run in that order.

Every wait in here is cooperative (``volttrontesting.waiting.wait_for`` sleeps with gevent), and the process should be
patched as an agent's is (:func:`interoperability.testing.plugin.patch_like_an_agent`) before the driver stack is
imported, so that library code's sleeps do not block the proxy manager's gevent server either.
"""
import logging
import time
from pathlib import Path

import pytest

from icm.resources.openfmb import bus as openfmb_bus
from protocol_proxy.manager.gevent import GeventProtocolProxyManager

from .agents import BusAdapterHarness, RtcParty
from .naming import (CLIENT_FORMAT, DNP3_CASE, OPENFMB_FAMILY, PROTO, SERVED_FORMAT, bridge_name, device_topic, openfmb_alias,
                     roles, rows_of)
from .parties import setup_dnp3, setup_sep2, setup_sunspec, wait_for
from .paths import MatrixOptions, MatrixPath, PathResult  # noqa: F401  (PathResult re-exported)
from .service import service_config, start_service
from .standins import LocalBus, OpenFmb
from .stimulus import AO_87_RAW, HZ, LIMIT_PCT, RESET_PCT, RTC_CAPACITY_KW, W
from .writers import AdapterWriter, DirectWriter, summary

_log = logging.getLogger(__name__)


def expect(view: dict, expected: dict, who: str = 'external party') -> tuple[bool, str]:
    """Every expected key against ``view``, numbers within 1e-6. Returns ``(ok, why)``."""
    bad = {k: view.get(k) for k, v in expected.items() if view.get(k) != pytest.approx(v, rel=0, abs=1e-6)}
    return not bad, ('' if not bad else f'{who} sees {bad}, expected {expected}')


def strip(results, prefix):
    return {t[len(prefix) + 1:]: v for t, v in results.items() if t.startswith(prefix + '/')}


def openfmb_root(family):
    return ('solarControl', 'solarControlFSCC', 'SolarControlScheduleFSCH') if family == 'solar' else \
           ('essControl', 'essControlFSCC', 'essControlScheduleFSCH')


def reading_key(family):
    return 'solarReading' if family == 'solar' else 'essReading'


def openfmb_reading(family):
    return {reading_key(family): {'readingMMXU': {'W': {'net': {'cVal': {'mag': W}}}, 'Hz': {'mag': HZ}}}}


def openfmb_control(family):
    a, b, c = openfmb_root(family)
    entry = {'startTime': {'seconds': int(time.time())},
             'control': {'limitWOperation': {'maxLimParameter': {'modEna': True}, 'wMaxSptVal': LIMIT_PCT}}}
    return {a: {b: {c: {'ValDCSG': {'crvPts': [entry]}}}}}


def reading_view(got, family):
    mmxu = got.get(reading_key(family), {}).get('readingMMXU', {})
    return {'W': mmxu.get('W', {}).get('net', {}).get('cVal', {}).get('mag'), 'Hz': mmxu.get('Hz', {}).get('mag')}


def control_view(got, family):
    a, b, c = openfmb_root(family)
    points = got.get(a, {}).get(b, {}).get(c, {}).get('ValDCSG', {}).get('crvPts') or []
    now = [p for p in points if 'startTime' not in p or int(p['startTime'].get('seconds') or 0) <= time.time()]
    operation = now[0].get('control', {}).get('limitWOperation', {}) if now else {}
    return ({'wMaxSptVal': operation.get('wMaxSptVal'), 'modEna': operation.get('maxLimParameter', {}).get('modEna')}, len(points))


class Matrix:
    """The parties, the service, the writer and (per the options) the bus adapter and the RTC agent, stood up by
    :meth:`start` and torn down by :meth:`close`; :meth:`run_path` runs one path and returns its :class:`PathResult`."""

    def __init__(self, work: Path, options: MatrixOptions = MatrixOptions()):
        self.work, self.options = Path(work), options
        self.parties = {}
        self.openfmb = self.bus = self.service = self.writer = self.bus_adapter = self.rtc = None
        self.startup_seconds = 0.0

    # ---- lifecycle ----------------------------------------------------------------------------------------------
    def start(self) -> 'Matrix':
        self.work.mkdir(parents=True, exist_ok=True)
        self.openfmb, self.bus = OpenFmb(), LocalBus()
        dnp3_rows = rows_of(DNP3_CASE / 'fake_dnp3_der.dnp3.csv')
        config, sep2_rows = service_config([r['volttron_point_name'] for r in dnp3_rows], rtc=self.options.rtc)
        self.service = start_service(config)
        t0 = time.time()
        self.parties['SunSpec'] = setup_sunspec()
        self.parties['DNP3'] = setup_dnp3()
        self.parties['2030.5'] = setup_sep2(sep2_rows, self.work)
        if self.options.writer == 'resource_bridge':
            self.writer = AdapterWriter(self.service, self.parties, self.bus, self.options.openfmb, self.options.rtc)
        else:
            self.writer = DirectWriter(self.service, self.parties, self.bus)
        if self.options.openfmb == 'bus':
            self.bus_adapter = BusAdapterHarness(self.service, self.writer, self.openfmb, self.bus, rtc=self.options.rtc)
        if self.options.rtc:
            self.rtc = RtcParty(self.bus)
        self.startup_seconds = time.time() - t0
        _log.info(f'matrix up in {self.startup_seconds:.1f}s: {self.describe()}')
        return self

    def describe(self) -> str:
        S, D, E = (self.parties.get(p) for p in ('SunSpec', 'DNP3', '2030.5'))
        return (f'modbus {len(S.client.point_map) if S else 0} points, dnp3 {len(D.client.point_map) if D else 0}, '
                f'2030.5 {len(E.client.point_map) if E else 0}; writer: {self.writer.name if self.writer else "-"}; '
                f'openfmb: {self.options.openfmb}' + ('; rtc' if self.options.rtc else ''))

    def close(self):
        if self.bus_adapter is not None:
            self.bus_adapter.stop()
            self.bus_adapter = None
        for p in self.parties.values():
            p.stop()
        self.parties.clear()
        # The managers are a process-wide cache: forget them, so that a matrix started next gets fresh proxies.
        GeventProtocolProxyManager.reset()

    def __enter__(self) -> 'Matrix':
        return self.start()

    def __exit__(self, *exc):
        self.close()

    # ---- running ------------------------------------------------------------------------------------------------
    def run_path(self, path: MatrixPath) -> PathResult:
        """Run one path; an exception becomes a failed result (logged with its traceback)."""
        t0 = time.time()
        try:
            if path.rtc:
                if self.rtc is None:
                    raise RuntimeError('the matrix was started without the RTC agent')
                result = self._run_rtc_control(path) if path.dst == 'RTC' else self._run_rtc_telemetry(path)
            elif path.src == 'OpenFMB':
                result = self._run_from_openfmb(path)
            else:
                message, src_fmt = (self._telemetry_source if path.kind == 'telemetry' else self._control_source)(path.src)
                if path.dst == 'OpenFMB':
                    result = self._run_to_openfmb(path, message, src_fmt)
                else:
                    result = self._run_device_path(path, message, src_fmt)
        except Exception as e:
            _log.exception(f'{path.kind} {path.src} -> {path.dst}')
            result = PathResult(path, False, detail=f'{type(e).__name__}: {e}', error=e)
        result.seconds = time.time() - t0
        _log.info(result.line())
        return result

    def run_round(self, paths) -> list[PathResult]:
        """Run these paths one after the other, in the given order."""
        return [self.run_path(p) for p in paths]

    # ---- sources: what our side has in hand after the external party acted; (message, its format) ---------------
    @property
    def _sunspec(self):
        return self.parties['SunSpec']

    @property
    def _dnp3(self):
        return self.parties['DNP3']

    @property
    def _sep2(self):
        return self.parties['2030.5']

    def _telemetry_source(self, src):
        """The external device reports W and Hz."""
        S, D, E = self._sunspec, self._dnp3, self._sep2
        if src == 'SunSpec':
            # External device = the served unit (its state set here); our master polls everything.
            r, e = S.served.set_multiple_points([(f'{S.served_prefix}/701_W', W), (f'{S.served_prefix}/701_Hz', HZ * 1000)])   # Hz_SF = -3
            assert not e, f'served unit state: {e}'
            r, e = S.client.get_multiple_points(list(S.client.point_map))
            assert not e, f'modbus poll errors: {list(e.items())[:3]}'
            return strip(r, S.client_prefix), CLIENT_FORMAT[src]
        if src == 'DNP3':
            r, e = D.served.set_multiple_points([(f'{D.served_prefix}/AI_537', W), (f'{D.served_prefix}/AI_536', HZ)])
            assert not e, f'served outstation state: {e}'
            r, e = D.client.get_multiple_points([f'{D.client_prefix}/{n}' for n in ('AI_536', 'AI_537')])
            assert not e, f'dnp3 poll errors: {e}'
            return strip(r, D.client_prefix), CLIENT_FORMAT[src]
        if src == '2030.5':
            # External DER client = our client interface posting upward; our served server receives the pushes.
            E.served_agent.clear()
            items = [(f'{E.client_prefix}/MirrorMeterReading_W', W), (f'{E.client_prefix}/MirrorMeterReading_Hz', HZ),
                     (f'{E.client_prefix}/DERSettings_setMaxW', 9000), (f'{E.client_prefix}/DERStatus_operationalModeStatus', 2)]
            r, e = E.client.set_multiple_points(items)
            assert not e, f'2030.5 client upward writes failed: {e}'
            names = {t.rsplit('/', 1)[-1] for t, _ in items}
            assert wait_for(lambda: names <= set(E.served_agent.flat(E.served_prefix)), 15), \
                f'served server did not push the reports: {sorted(E.served_agent.flat(E.served_prefix))}'
            return E.served_agent.flat(E.served_prefix), SERVED_FORMAT[src]
        raise ValueError(src)

    def _reset_sep2_control(self):
        """The DER client pushes a control topic only when its value changes, and every path orders the same limit:
        move the served control to a distinct value first and wait until the client has it, then clear the pushes."""
        E = self._sep2
        r, e = E.served.set_multiple_points([(f'{E.served_prefix}/DERControl_opModMaxLimW', RESET_PCT)])
        assert not e, f'2030.5 served reset write failed: {e}'
        assert wait_for(lambda: E.client_agent.flat(E.client_prefix).get('DERControl_opModMaxLimW') == RESET_PCT, 20), \
            f'client never saw the reset control: {E.client_agent.flat(E.client_prefix)}'
        E.client_agent.clear()

    def _control_source(self, src):
        """The external controller orders an enabled 50 % active power limit."""
        S, D, E = self._sunspec, self._dnp3, self._sep2
        if src == 'SunSpec':
            S.served_agent.clear()
            r, e = S.client.set_multiple_points([(f'{S.client_prefix}/704_WMaxLimPct', LIMIT_PCT), (f'{S.client_prefix}/704_WMaxLimPctEna', 1)])
            assert not e, f'modbus master write failed: {e}'
            assert wait_for(lambda: len(S.served_agent.flat(S.served_prefix)) >= 2), 'served unit did not push the master write'
            return S.served_agent.flat(S.served_prefix), SERVED_FORMAT[src]
        if src == 'DNP3':
            D.served_agent.clear()
            r, e = D.client.set_multiple_points([(f'{D.client_prefix}/AO_87', AO_87_RAW), (f'{D.client_prefix}/BO_17', True)])
            assert not e, f'dnp3 master write failed: {e}'
            assert wait_for(lambda: len(D.served_agent.flat(D.served_prefix)) >= 2), 'served outstation did not push the operate'
            return D.served_agent.flat(D.served_prefix), SERVED_FORMAT[src]
        if src == '2030.5':
            self._reset_sep2_control()
            r, e = E.served.set_multiple_points([(f'{E.served_prefix}/DERControl_opModMaxLimW', LIMIT_PCT)])
            assert not e, f'2030.5 served control write failed: {e}'
            assert wait_for(lambda: E.client_agent.flat(E.client_prefix).get('DERControl_opModMaxLimW') == LIMIT_PCT, 20), \
                f'client never received the control: {E.client_agent.flat(E.client_prefix)}'
            return E.client_agent.flat(E.client_prefix), CLIENT_FORMAT[src]
        raise ValueError(src)

    # ---- targets: prepare, then (after the write) look at the external party; (view, expected) -------------------
    def _before(self, kind, dst):
        S, D, E = self._sunspec, self._dnp3, self._sep2
        if kind == 'telemetry':
            if dst == '2030.5':
                E.served_agent.clear()
        elif dst == 'SunSpec':
            S.served_agent.clear()
        elif dst == 'DNP3':
            D.served_agent.clear()
        elif dst == '2030.5':
            self._reset_sep2_control()

    def _after(self, kind, dst):
        S, D, E = self._sunspec, self._dnp3, self._sep2
        if kind == 'telemetry':
            if dst == 'SunSpec':
                view, _ = S.client.get_multiple_points([f'{S.client_prefix}/701_W', f'{S.client_prefix}/701_Hz'])
                return strip(view, S.client_prefix), {'701_W': W, '701_Hz': HZ * 1000}
            if dst == 'DNP3':
                view, _ = D.client.get_multiple_points([f'{D.client_prefix}/AI_537', f'{D.client_prefix}/AI_536'])
                return strip(view, D.client_prefix), {'AI_537': W, 'AI_536': HZ}
            wait_for(lambda: {'MirrorMeterReading_W', 'MirrorMeterReading_Hz'} <= set(E.served_agent.flat(E.served_prefix)), 15)
            return E.served_agent.flat(E.served_prefix), {'MirrorMeterReading_W': W, 'MirrorMeterReading_Hz': HZ}
        if dst == 'SunSpec':
            wait_for(lambda: '704_WMaxLimPct' in S.served_agent.flat(S.served_prefix))
            return S.served_agent.flat(S.served_prefix), {'704_WMaxLimPct': LIMIT_PCT, '704_WMaxLimPctEna': 1}
        if dst == 'DNP3':
            wait_for(lambda: 'AO_87' in D.served_agent.flat(D.served_prefix))
            return D.served_agent.flat(D.served_prefix), {'AO_87': AO_87_RAW, 'BO_17': True}
        wait_for(lambda: E.client_agent.flat(E.client_prefix).get('DERControl_opModMaxLimW') is not None, 20)
        return E.client_agent.flat(E.client_prefix), {'DERControl_opModMaxLimW': LIMIT_PCT}

    def _bridge_reports(self, since, kind, src, dst):
        topic = f'resource_bridge/{bridge_name(kind, src, dst)}'
        return topic, [m for t, h, m in self.bus.published[since:] if t == topic]

    def _run_device_path(self, path, message, src_fmt):
        """A device-to-device path through the configured writer."""
        kind, src, dst = path.kind, path.src, path.dst
        self._before(kind, dst)
        prefix = device_topic(dst, roles(kind, src, dst)[1])
        via, wrote, report_topic = self.writer.write(message, src_fmt, dst, prefix, kind=kind, src=src)
        ok, why = expect(*self._after(kind, dst))
        return PathResult(path, ok, via, f'{wrote}; {why}', report_topic)

    def _run_to_openfmb(self, path, message, src_fmt):
        """A device publication becomes an OpenFMB profile at the broker."""
        kind, src = path.kind, path.src
        family = OPENFMB_FAMILY[src]
        role = roles(kind, src, 'OpenFMB')[0]
        proto = PROTO[family][0 if kind == 'telemetry' else 1]
        alias_topic = openfmb_bus.topic_of(openfmb_alias(src, role, 'reading' if kind == 'telemetry' else 'control'))
        report_topic = None
        if self.options.openfmb == 'harness':
            out, retention, via = self.writer.chain(src_fmt, f'openfmb.{family}.{"reading" if kind == "telemetry" else "control"}', message)
            got = self.openfmb.publish(proto, out, alias_topic)
            how = f'retention {retention:.2f}, {summary(out)}'
        else:
            self.openfmb.client.publish.reset_mock()
            since = len(self.bus.published)
            # The source device publishes: a poll on /all, a served device's pushes on /multi.
            suffix = 'all' if role == 'client' else 'multi'
            self.bus.publish('pubsub', topic=f'{device_topic(src, role)}/{suffix}', headers={}, message=[message, {}])
            got = self.openfmb.broker_got(alias_topic, proto)
            topic, reports = self._bridge_reports(since, kind, src, 'OpenFMB')
            via = reports[-1]['path'] if reports else ['(no bridge report)']
            report_topic = topic if reports else None
            how = f'{self.options.openfmb}: broker got {"a" if got is not None else "no"} {proto} on {alias_topic}'
        if kind == 'telemetry':
            ok, why = expect(reading_view(got or {}, family), {'W': W, 'Hz': HZ})
        else:
            view, count = control_view(got or {}, family)
            ok, why = expect(view, {'wMaxSptVal': LIMIT_PCT, 'modEna': True})
            how += f', {count} schedule entries'
        return PathResult(path, ok, via, f'{how}; {why}', report_topic)

    def _run_from_openfmb(self, path):
        """An OpenFMB profile from the broker reaches the device."""
        kind, dst = path.kind, path.dst
        family = OPENFMB_FAMILY[dst]
        role = roles(kind, 'OpenFMB', dst)[1]
        proto = PROTO[family][0 if kind == 'telemetry' else 1]
        payload = openfmb_reading(family) if kind == 'telemetry' else openfmb_control(family)
        alias_topic = openfmb_bus.topic_of(openfmb_alias(dst, role, 'reading' if kind == 'telemetry' else 'control'))
        message, raw = self.openfmb.receive(proto, payload, alias_topic)
        self._before(kind, dst)
        report_topic = None
        if self.options.openfmb == 'harness':
            via, wrote, _ = self.writer.write_direct(message, f'openfmb.{family}.{"reading" if kind == "telemetry" else "control"}', dst,
                                                     device_topic(dst, role))
        else:
            self.openfmb.client.publish.reset_mock()
            since = len(self.bus.published)
            self.bus_adapter.inbound(raw)
            topic, reports = self._bridge_reports(since, kind, 'OpenFMB', dst)
            results_to_remote = [c.args[0] for c in self.openfmb.client.publish.call_args_list if c.args[0].endswith('/result')]
            if reports:
                report_topic = topic
                via, wrote = reports[-1]['path'], f'{self.options.openfmb}: {len(reports[-1]["written"])} written via bridge' + \
                    (f', errors {list(reports[-1]["errors"].items())[:2]}' if reports[-1]['errors'] else '')
            else:
                via, wrote = ['(bus adapter -> resource bridge write RPC)'], f'{self.options.openfmb}: result to remote on {results_to_remote}'
        ok, why = expect(*self._after(kind, dst))
        return PathResult(path, ok, via, f'{wrote}; {why}', report_topic)

    # ---- the RTC agent ------------------------------------------------------------------------------------------
    def _rtc_after_telemetry(self, dst):
        """The RTC agent reports no frequency, so its telemetry is checked on W alone."""
        S, D, E = self._sunspec, self._dnp3, self._sep2
        if dst == 'SunSpec':
            view, _ = S.client.get_multiple_points([f'{S.client_prefix}/701_W'])
            return strip(view, S.client_prefix), {'701_W': W}
        if dst == 'DNP3':
            view, _ = D.client.get_multiple_points([f'{D.client_prefix}/AI_537'])
            return strip(view, D.client_prefix), {'AI_537': W}
        wait_for(lambda: 'MirrorMeterReading_W' in E.served_agent.flat(E.served_prefix), 15)
        return E.served_agent.flat(E.served_prefix), {'MirrorMeterReading_W': W}

    def _run_rtc_telemetry(self, path):
        """The RTC agent publishes its status; the Resource Bridge carries its power to the device or the broker."""
        dst = path.dst
        since = len(self.bus.published)
        if dst == 'OpenFMB':
            self.openfmb.client.publish.reset_mock()
            alias_topic = openfmb_bus.topic_of(openfmb_alias('RTC', 'rtc', 'reading'))
            self.rtc.tick()
            got = self.openfmb.broker_got(alias_topic, PROTO['ess'][0])
            ok, why = expect(reading_view(got or {}, 'ess'), {'W': W})
            detail = f'broker got {"a" if got is not None else "no"} {PROTO["ess"][0]} on {alias_topic}'
        else:
            self._before('telemetry', dst)
            self.rtc.tick()
            ok, why = expect(*self._rtc_after_telemetry(dst))
            detail = 'status published'
        topic, reports = self._bridge_reports(since, 'telemetry', 'RTC', dst)
        via = reports[-1]['path'] if reports else '?'
        if reports:
            detail += f', retention {reports[-1]["retention"]:.2f}, {len(reports[-1].get("written", []))} written'
        return PathResult(path, ok, via, f'{detail}; {why}', topic if reports else None)

    def _run_rtc_control(self, path):
        """An external controller's enabled 50 % limit reaches the RTC agent's Active Power Limit mode."""
        src = path.src
        self.rtc.reset()
        since = len(self.bus.published)
        if src == 'OpenFMB':
            self.openfmb.client.publish.reset_mock()
            alias_topic = openfmb_bus.topic_of(openfmb_alias('RTC', 'rtc', 'control'))
            _, raw = self.openfmb.receive(PROTO['ess'][1], openfmb_control('ess'), alias_topic)
            self.bus_adapter.inbound(raw)
            wrote = 'bus adapter relay, bridge to the agent'
        else:
            message, src_fmt = self._control_source(src)
            _, wrote, _ = self.writer.write(message, src_fmt, 'RTC', None, kind='control', src=src)
        self.rtc.tick()
        topic, reports = self._bridge_reports(since, 'control', src, 'RTC')
        via = reports[-1]['path'] if reports else '?'
        ok, why = expect(self.rtc.limit_view(), {'LimW': LIMIT_PCT, 'ModEna': True, 'bound_hi_kw': RTC_CAPACITY_KW * LIMIT_PCT / 100,
                                                  'output_kw': W / 1000})
        return PathResult(path, ok, via, f'{wrote}; {why}', topic if reports else None)
