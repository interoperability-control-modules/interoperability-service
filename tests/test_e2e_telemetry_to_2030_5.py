"""End-to-end telemetry from a SunSpec inverter and an IEEE 1815.2 outstation into an IEEE 2030.5 server.

Sources: the SunSpec inverter is the fake driver's publish of the generated fake_sunspec case (registry starting values,
the case's premise); the 1815.2 outstation is a dnp3py outstation (``dnp3_outstation_sim.py``) polled through the DNP3
driver interface and the real DNP3 proxy. Each driver message ([values, meta]) goes through the chain the service would
use for a write to the 2030.5 mirror (device format -> protocol -> 2030.5 -> mirror points), the mirror points are
written through the ieee2030_5 interface (real proxy) to the GridAPPS-D Go sep2server in Docker, and the server's copies
are read back over mutual TLS. Each stage is a module-scoped fixture; the tests check one stage each, in order.

Needs the modular driver stack, both proxies, dnp3py and Docker; skipped otherwise. ``SEP2_E2E_KEEP=1`` leaves the
server container running afterwards.
"""
import asyncio
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

for module in ('volttron.driver.interfaces.dnp3.dnp3', 'volttron.driver.interfaces.ieee2030_5.ieee2030_5',
               'protocol_proxy.protocol.dnp3', 'protocol_proxy.protocol.ieee2030_5', 'dnp3.outstation', 'volttrontesting.waiting'):
    pytest.importorskip(module)
if shutil.which('docker') is None or subprocess.run(['docker', 'version'], capture_output=True).returncode != 0:
    pytest.skip('Docker is not available', allow_module_level=True)

import gevent                                                                                       # noqa: E402
from volttrontesting.waiting import free_port, port_open, wait_for                                  # noqa: E402

from volttron.driver.base.config import RemoteConfig                                                # noqa: E402
from volttron.driver.interfaces.dnp3.config import Dnp3PointConfig                                  # noqa: E402
from volttron.driver.interfaces.dnp3.dnp3 import Dnp3                                               # noqa: E402
from volttron.driver.interfaces.ieee2030_5.config import Ieee2030_5PointConfig                      # noqa: E402
from volttron.driver.interfaces.ieee2030_5.ieee2030_5 import Ieee2030_5                             # noqa: E402
from volttron.driver.interfaces.ieee2030_5.testing import Sep2Server, ensure_image, generate_certs, write_fixture  # noqa: E402
from protocol_proxy.protocol.ieee2030_5.identity import lfdi_from_cert, sfdi_from_lfdi              # noqa: E402
from protocol_proxy.protocol.ieee2030_5.models import sep                                           # noqa: E402
from protocol_proxy.protocol.ieee2030_5.transport import Sep2Http                                   # noqa: E402

from icm.transforms.parser import TransformParser                                                   # noqa: E402
from presentation_service.discovery import ieee2030_5 as mirror_gen                                     # noqa: E402
from presentation_service.testing.naming import DNP3_CASE, SUNSPEC_CASE, rows_of                        # noqa: E402

OUTSTATION = Path(__file__).with_name('dnp3_outstation_sim.py')
DNP3_TOPIC, SEP2_TOPIC = 'devices/site1/feeder1/der', 'devices/site1/feeder1/der_sep2'
# Raw outstation values: system meter (multiplier 1) and the nameplate voltages AI_2/AI_3 (multiplier 0.1).
METER = {'AI_536': 60, 'AI_537': 12500, 'AI_541': -300, 'AI_547': 2400, 'AI_549': 2410, 'AI_551': 2390, 'AI_554': 52, 'AI_2': 2110, 'AI_3': 2640}
# Known convention gap, not a transport one: sunspec maps the manufacturer *name* (1_Mn) onto DeviceInformation.mfID,
# which the schema types as the manufacturer's PEN (an integer); the proxy rightly refuses the string.
# sep2server implements no DeviceInformation resource (no /edev/{id}/di route), so those rows cannot land anywhere.
SKIP = {'DeviceInformation_mfID'}


class DriverAgentStub:
    class core:
        spawn = staticmethod(gevent.spawn)

    def __init__(self):
        self.pushed = []

    def publish_push(self, result):
        self.pushed.append(result)


def fake_driver_message(registry_csv):
    """What the fake driver publishes: [values, meta] from the registry's starting values."""
    values, meta = {}, {}
    for row in rows_of(registry_csv):
        raw, kind = row['starting_value'], row['type']
        if raw == '':
            continue
        values[row['volttron_point_name']] = float(raw) if kind == 'float' else int(raw) if kind == 'int' else \
            raw.strip().lower() == 'true' if kind == 'boolean' else raw
        meta[row['volttron_point_name']] = {'units': row.get('units', ''), 'type': kind, 'tz': 'UTC'}
    return [values, meta]


def driver_message(iface, results):
    values = {topic.rsplit('/', 1)[-1]: value for topic, value in results.items()}

    def ts_type(register):
        return 'boolean' if register.python_type is bool else 'integer' if register.python_type is int else 'float'
    meta = {topic.rsplit('/', 1)[-1]: {'units': register.get_units(), 'type': ts_type(register), 'tz': 'UTC'}
            for topic, register in iface.point_map.items()}
    return [values, meta]


def quantity(value):
    return None if value is None else value.value * 10 ** (value.multiplier or 0)


def execute(chain, message):
    return TransformParser().build_transform_from_schema(chain).execute(message)


# ---- the parties: the 2030.5 server in Docker and the 1815.2 outstation ----------------------------------------------
@pytest.fixture(scope='module')
def work(tmp_path_factory):
    return tmp_path_factory.mktemp('sep2tele')


@pytest.fixture(scope='module')
def server(work):
    ensure_image()
    certs = generate_certs(work / 'tls')
    lfdi = lfdi_from_cert(certs['device_cert'])
    fixture = work / 'fixture' / 'boot.yaml'
    fixture.parent.mkdir(exist_ok=True)
    write_fixture(fixture, lfdi, sfdi_from_lfdi(lfdi))
    port, admin_port = free_port(), free_port()
    server = Sep2Server(work / 'tls', fixture, port, admin_port, name=f'sep2tele-{port}')
    server.start()
    try:
        yield SimpleNamespace(server=server, certs=certs, lfdi=lfdi)
    finally:
        if os.environ.get('SEP2_E2E_KEEP') != '1':
            server.stop()


def fetch(server, href, cls):
    async def go():
        http = Sep2Http(server.server.url, cert_path=str(server.certs['device_cert']), key_path=str(server.certs['device_key']),
                        ca_path=str(server.certs['ca']), retries=1)
        try:
            return await http.get(href, cls)
        finally:
            await http.aclose()
    return asyncio.run(go())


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


# ---- 1. the service's registries and the two mirrors -----------------------------------------------------------------
@pytest.fixture(scope='module')
def registries():
    sunspec = mirror_gen.load_registry(SUNSPEC_CASE / 'presentation_config.json')
    fragment = json.loads((SUNSPEC_CASE / 'fake_sunspec_pv_sep2.presentation.json').read_text())
    sunspec.declare_format('fake_sunspec_pv_sep2', **fragment['formats']['fake_sunspec_pv_sep2'])
    sunspec.update_registry(fragment['transforms'])
    dnp3 = mirror_gen.load_registry(DNP3_CASE / 'presentation_config.json')
    dnp3_mirror = mirror_gen.discover_mirror(dnp3, 'fake_dnp3_der')
    fragment = mirror_gen.presentation_fragment('fake_dnp3_der_sep2', dnp3_mirror, SEP2_TOPIC, ['site1', 'der_sep2'])
    dnp3.declare_format('fake_dnp3_der_sep2', **fragment['formats']['fake_dnp3_der_sep2'])
    dnp3.update_registry(fragment['transforms'])
    return SimpleNamespace(sunspec=sunspec, dnp3=dnp3, dnp3_mirror=dnp3_mirror,
                           sunspec_chain=sunspec.lookup_scored('fake_sunspec_pv', 'fake_sunspec_pv_sep2'),
                           dnp3_chain=dnp3.lookup_scored('fake_dnp3_der', 'fake_dnp3_der_sep2'))


def test_service_chains_reach_both_2030_5_mirrors(registries):
    sunspec_path, dnp3_path = registries.sunspec_chain[2], registries.dnp3_chain[2]
    assert sunspec_path == ['fake_sunspec_pv', 'sunspec', '2030.5', 'fake_sunspec_pv_sep2']
    assert dnp3_path == ['fake_dnp3_der', '1815.2.inputs', '2030.5', 'fake_dnp3_der_sep2']


# ---- 2. the ieee2030_5 interface for the mirror, registry = union of both mirrors' rows -------------------------------
@pytest.fixture(scope='module')
def sep2(server, registries):
    rows = {r['volttron_point_name']: r for r in rows_of(SUNSPEC_CASE / 'fake_sunspec_pv_sep2.ieee2030_5.csv')}
    for r in mirror_gen.registry_rows(registries.dnp3_mirror):
        rows.setdefault(r['volttron_point_name'], r)
    certs = server.certs
    Ieee2030_5.default_config = {}
    iface = Ieee2030_5(RemoteConfig(driver_type='ieee2030_5', server_url=server.server.url, cert_path=str(certs['device_cert']),
                                    key_path=str(certs['device_key']), ca_path=str(certs['ca']), subscribe=True,
                                    notify_host='127.0.0.1', notify_bind_host='127.0.0.1', notify_port=free_port(),
                                    notify_cert_path=str(certs['notify_cert']), notify_key_path=str(certs['notify_key']),
                                    poll_rate_ceiling=600, response_timeout=10), driver_agent=DriverAgentStub())
    for row in rows.values():
        iface.insert_register(iface.create_register(Ieee2030_5PointConfig(**row)), SEP2_TOPIC)
    iface.finalize_setup(initial_setup=True)
    iface.rows = rows
    return iface


def describe(iface):
    result, errors = iface.parse_proxy_response(iface._send('DESCRIBE_SERVER', iface.config.identity_fields()), ['server'])
    return result if not errors else {}


def writable_here(sep2, name):
    return f'{SEP2_TOPIC}/{name}' in sep2.point_map and name not in SKIP and not name.startswith('DeviceInformation_')


def test_interface_registered_the_mirror_with_the_server(sep2):
    wait_for(lambda: describe(sep2).get('ready') is True, 30, 0.25)
    d = describe(sep2)
    assert d.get('ready') is True and d.get('der') == '/edev/1/der/1' and d.get('mup'), \
        f"{len(sep2.rows)} rows, {json.dumps({k: d.get(k) for k in ('end_device', 'der', 'mup', 'subscriptions')})}"


# ---- 3. SunSpec inverter -> sunspec -> 2030.5 -> mirror points -> server ------------------------------------------------
@pytest.fixture(scope='module')
def sunspec(registries):
    message = fake_driver_message(SUNSPEC_CASE / 'fake_sunspec_pv.fake.csv')
    return SimpleNamespace(points=execute(registries.sunspec_chain[0], message),
                           as_2030_5=execute(registries.sunspec.lookup('fake_sunspec_pv', '2030.5'), message))


@pytest.fixture(scope='module')
def sunspec_written(sep2, sunspec):
    items = [(f'{SEP2_TOPIC}/{name}', value) for name, value in sunspec.points.items() if writable_here(sep2, name)]
    results, errors = sep2.set_multiple_points(items)
    return SimpleNamespace(items=items, results=results, errors=errors)


def test_sunspec_chain_yields_upward_mirror_points_matching_the_2030_5_message(sunspec):
    points, message = sunspec.points, sunspec.as_2030_5
    assert points and all(not k.startswith(('DERControl', 'DERCurve')) for k in points), sorted(points)
    assert points['DERSettings_setMaxW'] == message['DERSettings']['setMaxW']
    assert points['MirrorMeterReading_W'] == message['MirrorMeterReading']['W']


def test_sunspec_mirror_points_written_through_the_interface(sunspec_written):
    w = sunspec_written
    assert len(w.results) == len(w.items) and not w.errors, f'{len(w.results)} written, errors {list(w.errors.items())[:3]}'


def test_server_holds_the_inverters_settings_capability_and_status(server, sunspec, sunspec_written):
    settings = fetch(server, '/edev/1/der/1/derg', sep.DERSettings)
    capability = fetch(server, '/edev/1/der/1/dercap', sep.DERCapability)
    status = fetch(server, '/edev/1/der/1/ders', sep.DERStatus)
    message = sunspec.as_2030_5
    assert quantity(settings.setMaxW) == message['DERSettings']['setMaxW']
    assert quantity(capability.rtgMaxW) == message['DERCapability']['rtgMaxW']
    assert status.operationalModeStatus is not None, 'the server holds no DERStatus.operationalModeStatus'
    assert status.operationalModeStatus.value == message['DERStatus']['operationalModeStatus']


def test_server_accepted_the_inverters_meter_readings_under_our_mirror_usage_point(server, sep2, sunspec_written):
    # sep2server accepts MirrorMeterReading POSTs (201 + Location) but exposes neither them nor a UsagePoint for them,
    # so the server-side evidence is the MirrorUsagePoint under our LFDI plus the Locations it returned per reading.
    mups = fetch(server, '/mup', sep.MirrorUsagePointList)
    mine = [m for m in mups.MirrorUsagePoint if m.deviceLFDI and m.deviceLFDI.hex().upper() == server.lfdi]
    reading_topics = [t for t, _ in sunspec_written.items if '/MirrorMeterReading_' in t]
    raw, raw_errors = sep2.parse_proxy_response(sep2._send('WRITE_RESOURCES', {**sep2.config.identity_fields(), 'values': dict(
        (t, v) for t, v in sunspec_written.items if t in reading_topics)}), reading_topics)
    posted = {t: raw.get(t, {}).get('href', '') for t in reading_topics}
    assert mine and not raw_errors, f'MirrorUsagePoints {[m.href for m in mups.MirrorUsagePoint]}, errors {raw_errors}'
    assert len(posted) >= 8 and all(h.startswith(mine[0].href + '/mr/') for h in posted.values()), \
        f'{len(posted)} readings, e.g. {list(posted.items())[:1]}'


def test_driver_reads_back_what_the_inverter_sent(sep2, sunspec, sunspec_written):
    readback = sep2.get_multiple_points([f'{SEP2_TOPIC}/MirrorMeterReading_W', f'{SEP2_TOPIC}/DERSettings_setMaxW'])[0]
    assert readback.get(f'{SEP2_TOPIC}/MirrorMeterReading_W') == sunspec.points['MirrorMeterReading_W'], str(readback)
    assert readback.get(f'{SEP2_TOPIC}/DERSettings_setMaxW') == sunspec.points['DERSettings_setMaxW'], str(readback)


# ---- 4. 1815.2 outstation -> DNP3 proxy -> driver message -> 1815.2.inputs -> 2030.5 -> mirror points -> server -------
@pytest.fixture(scope='module')
def dnp3_rows():
    return rows_of(DNP3_CASE / 'fake_dnp3_der.dnp3.csv')


@pytest.fixture(scope='module')
def dnp3_poll(outstation_port, dnp3_rows, sunspec_written):
    Dnp3.default_config = {}
    device = json.loads((DNP3_CASE / 'fake_dnp3_der.dnp3.device.json').read_text())
    dnp3 = Dnp3(RemoteConfig(**{**device['remote_config'], 'outstation_ip': '127.0.0.1', 'port': outstation_port, 'response_timeout': 5,
                                'read_mode': 'class'}), driver_agent=DriverAgentStub())
    for row in dnp3_rows:
        dnp3.insert_register(dnp3.create_register(Dnp3PointConfig(**row)), DNP3_TOPIC)
    dnp3.finalize_setup(initial_setup=True)
    results, errors = dnp3.get_multiple_points(list(dnp3.point_map))
    return SimpleNamespace(iface=dnp3, results=results, errors=errors)


@pytest.fixture(scope='module')
def dnp3_points(registries, dnp3_poll):
    message = driver_message(dnp3_poll.iface, dnp3_poll.results)
    return SimpleNamespace(points=execute(registries.dnp3_chain[0], message),
                           as_2030_5=execute(registries.dnp3.lookup('fake_dnp3_der', '2030.5'), message))


@pytest.fixture(scope='module')
def dnp3_written(sep2, dnp3_points):
    items = [(f'{SEP2_TOPIC}/{name}', value) for name, value in dnp3_points.points.items() if writable_here(sep2, name)]
    results, errors = sep2.set_multiple_points(items)
    return SimpleNamespace(items=items, results=results, errors=errors)


def test_dnp3_proxy_polls_the_outstation(dnp3_poll, dnp3_rows):
    r = dnp3_poll.results
    assert len(r) == len(dnp3_rows) and not dnp3_poll.errors, f'{len(r)} values, {len(dnp3_poll.errors)} errors'
    assert r.get(f'{DNP3_TOPIC}/AI_537') == 12500.0 and r.get(f'{DNP3_TOPIC}/AI_536') == 60.0


def test_1815_2_chain_yields_the_meter_readings_and_nameplate_as_mirror_points(dnp3_points):
    p = dnp3_points.points
    assert (p.get('MirrorMeterReading_W'), p.get('MirrorMeterReading_var'), p.get('MirrorMeterReading_Hz'),
            p.get('MirrorMeterReading_V_PhaseA')) == (12500, -300, 60, 2400)
    assert p.get('DERCapability_rtgMinV') == pytest.approx(211.0) and p.get('DERCapability_rtgMaxV') == pytest.approx(264.0)
    assert p['MirrorMeterReading_W'] == dnp3_points.as_2030_5['MirrorMeterReading']['W']


def test_1815_2_mirror_points_written_through_the_interface(dnp3_written):
    w = dnp3_written
    assert len(w.results) == len(w.items) and not w.errors, f'{len(w.results)} written, errors {list(w.errors.items())[:3]}'


def test_server_holds_the_outstations_nameplate_voltage(server, dnp3_written):
    # sep2server's DERCapability keeps rtgMaxV but drops rtgMinV (and rtgVNom, rtgOverExcitedPF): its model is a subset.
    capability = fetch(server, '/edev/1/der/1/dercap', sep.DERCapability)
    assert (quantity(capability.rtgMaxV), quantity(capability.rtgMaxW)) == (264, 0), '0.1 multiplier applied by the transform'


def test_driver_reads_back_the_outstations_readings(sep2, dnp3_written):
    readback = sep2.get_multiple_points([f'{SEP2_TOPIC}/MirrorMeterReading_W', f'{SEP2_TOPIC}/MirrorMeterReading_var'])[0]
    assert (readback.get(f'{SEP2_TOPIC}/MirrorMeterReading_W'), readback.get(f'{SEP2_TOPIC}/MirrorMeterReading_var')) == (12500, -300), \
        str(readback)
