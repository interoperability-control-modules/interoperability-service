"""The protocol parties of the in-process matrix: each protocol stood up in both roles through its real driver
interface and one real proxy subprocess.

* SunSpec: a Modbus unit the platform serves (``driver_role: slave``, the fake_sunspec_pv registry with its default
  values) and a Modbus master reading it. The served unit plays the external SunSpec device when SunSpec is the source
  of telemetry or the target of control; the master plays the external SunSpec master when SunSpec is the source of
  control or the target of telemetry.
* DNP3: an outstation the platform serves (``driver_role: outstation``, the fake_dnp3_der registry) and a master.
* IEEE 2030.5: a CSIP server the platform serves (``driver_role: server``, over mutual TLS) and a DER client registered
  with it, both on the fake_sunspec_pv_sep2 mirror rows.

A served device and a client-role device of the same protocol are different devices to the service, with their own
device formats (see ``presentation_service.testing.service``).
"""
import json
from functools import partial
from pathlib import Path

import gevent
from volttrontesting.waiting import free_port, wait_for as _wait_for

from volttron.driver.base.config import RemoteConfig
from volttron.driver.interfaces.dnp3.config import Dnp3PointConfig
from volttron.driver.interfaces.dnp3.dnp3 import Dnp3
from volttron.driver.interfaces.ieee2030_5.config import Ieee2030_5PointConfig
from volttron.driver.interfaces.ieee2030_5.ieee2030_5 import Ieee2030_5
from volttron.driver.interfaces.ieee2030_5.testing import generate_local_certs
from volttron.driver.interfaces.modbus.config import ModbusPointConfig
from volttron.driver.interfaces.modbus.modbus import Modbus
from protocol_proxy.protocol.ieee2030_5.identity import lfdi_from_cert

from .naming import DNP3_CASE, SUNSPEC_CASE, device_topic, rows_of
from .stimulus import PIN

# The matrix's waits let exceptions through: a predicate that raises is a bug here, not a service starting up.
wait_for = partial(_wait_for, ignore=())


class DriverAgentStub:
    """What an interface needs of its driver agent: a spawn and a sink for the pushes a served interface makes."""
    class core:
        spawn = staticmethod(gevent.spawn)

    def __init__(self):
        self.pushed = []

    def publish_push(self, result):
        self.pushed.append(dict(result))

    def flat(self, prefix=None):
        out = {}
        for values in self.pushed:
            out.update(values)
        if prefix is None:
            return out
        return {t[len(prefix) + 1:]: v for t, v in out.items() if t.startswith(prefix + '/')}

    def clear(self):
        self.pushed.clear()


class Party:
    """One protocol in both roles: ``client`` (master/DER client) and ``served`` (slave/outstation/server)."""
    def __init__(self, name):
        self.name = name
        self.client = self.served = None
        self.client_agent, self.served_agent = DriverAgentStub(), DriverAgentStub()
        self.client_prefix, self.served_prefix = device_topic(name, 'client'), device_topic(name, 'served')

    def interface(self, prefix):
        return self.client if prefix == self.client_prefix else self.served

    def write(self, iface, prefix, values):
        """Write a chain's output through an interface, skipping points it does not have (the direct writer)."""
        items = [(f'{prefix}/{k}', v) for k, v in values.items() if f'{prefix}/{k}' in iface.point_map]
        if not items:
            return {}, {}, 0
        r, e = iface.set_multiple_points(items)
        return r, e, len(items)

    def stop(self):
        for iface in (self.client, self.served):
            if iface is not None and iface.ppm is not None:
                for peer in list(getattr(iface.ppm, 'peers', {}).values()):
                    proc = getattr(peer, 'process', None)
                    if proc:
                        proc.terminate()


def setup_sunspec():
    p = Party('SunSpec')
    port = free_port()
    rows = rows_of(SUNSPEC_CASE / 'fake_sunspec_pv.modbus.csv')
    Modbus.default_config = {}
    p.served = Modbus(RemoteConfig(driver_type='modbus', driver_role='slave', transport_protocol='tcp', bind_host='127.0.0.1',
                                   port=port, unit_id=1), driver_agent=p.served_agent)
    # Served rows: the platform writes every point (so no Writable column); the master may write the control points.
    served_rows = [{**{k: v for k, v in r.items() if k != 'writable'}, 'remote_writable': r['writable'].strip().upper() == 'TRUE'} for r in rows]
    for row in p.served.prepare_registry_config(served_rows, p.served.config):
        p.served.insert_register(p.served.create_register(ModbusPointConfig(**row)), p.served_prefix)
    p.served.finalize_setup(initial_setup=True)
    assert p.served.proxy_peer is not None and p.served.proxy_peer.socket_params is not None, 'modbus proxy'
    assert wait_for(lambda: f'{p.served_prefix}/701_W' in p.served_agent.flat(), 10), 'served Modbus unit never pushed its table'
    p.client = Modbus(RemoteConfig(driver_type='modbus', transport_protocol='tcp', device_address='127.0.0.1', port=port, unit_id=1,
                                   timeout=5), driver_agent=p.client_agent)
    for row in rows:
        p.client.insert_register(p.client.create_register(ModbusPointConfig(**row)), p.client_prefix)
    p.client.finalize_setup(initial_setup=True)
    assert p.client.proxy_peer is p.served.proxy_peer, 'modbus master on another proxy'
    return p


def setup_dnp3():
    p = Party('DNP3')
    port = free_port()
    rows = rows_of(DNP3_CASE / 'fake_dnp3_der.dnp3.csv')
    device = json.loads((DNP3_CASE / 'fake_dnp3_der.dnp3.device.json').read_text())['remote_config']
    Dnp3.default_config = {}
    p.served = Dnp3(RemoteConfig(driver_type='dnp3', driver_role='outstation', bind_host='127.0.0.1', port=port,
                                 master_id=device['master_id'], outstation_id=device['outstation_id']), driver_agent=p.served_agent)
    served_rows = [{k: v for k, v in r.items() if k != 'writable'} for r in rows]
    for row in p.served.prepare_registry_config(served_rows, p.served.config):
        p.served.insert_register(p.served.create_register(Dnp3PointConfig(**row)), p.served_prefix)
    p.served.finalize_setup(initial_setup=True)
    assert p.served.proxy_peer is not None and p.served.proxy_peer.socket_params is not None, 'dnp3 proxy'
    p.client = Dnp3(RemoteConfig(**{**device, 'outstation_ip': '127.0.0.1', 'port': port, 'response_timeout': 5,
                                    'integrity_poll_interval': 0}), driver_agent=p.client_agent)
    for row in rows:
        p.client.insert_register(p.client.create_register(Dnp3PointConfig(**row)), p.client_prefix)
    p.client.finalize_setup(initial_setup=True)
    assert p.client.proxy_peer is p.served.proxy_peer, 'dnp3 master on another proxy'
    return p


def setup_sep2(rows, work: Path):
    """Both 2030.5 roles on the mirror ``rows``; certificates and the server's state go under ``work``."""
    p = Party('2030.5')
    port, notify_port = free_port(), free_port()
    certs = generate_local_certs(work / 'tls')
    lfdi = lfdi_from_cert(certs['device_cert'])
    Ieee2030_5.default_config = {}
    p.served = Ieee2030_5(RemoteConfig(driver_type='ieee2030_5', driver_role='server', bind_host='127.0.0.1', port=port,
                                       cert_path=str(certs['server_cert']), key_path=str(certs['server_key']), ca_path=str(certs['ca']),
                                       client_lfdi=lfdi, client_pin=PIN, poll_rate=2, immediate_control_duration=300,
                                       state_dir=str(work / 'state')), driver_agent=p.served_agent)
    # In the server role 'writable' means written by the platform (the downward resources); the mirror rows' Writable
    # column describes the client role, so it is dropped and the server-role default applies.
    served_rows = [{k: v for k, v in r.items() if k != 'writable'} for r in rows]
    for row in p.served.prepare_registry_config(served_rows, p.served.config):
        p.served.insert_register(p.served.create_register(Ieee2030_5PointConfig(**row)), p.served_prefix)
    p.served.finalize_setup(initial_setup=True)
    assert p.served.proxy_peer is not None and p.served.proxy_peer.socket_params is not None, '2030.5 proxy'
    p.client = Ieee2030_5(RemoteConfig(driver_type='ieee2030_5', server_url=f'https://127.0.0.1:{port}', cert_path=str(certs['device_cert']),
                                       key_path=str(certs['device_key']), ca_path=str(certs['ca']), pin=PIN, subscribe=True,
                                       notify_host='127.0.0.1', notify_bind_host='127.0.0.1', notify_port=notify_port,
                                       notify_cert_path=str(certs['notify_cert']), notify_key_path=str(certs['notify_key']),
                                       poll_rate_floor=1, poll_rate_ceiling=5, response_timeout=10), driver_agent=p.client_agent)
    for row in rows:
        p.client.insert_register(p.client.create_register(Ieee2030_5PointConfig(**row)), p.client_prefix)
    p.client.finalize_setup(initial_setup=True)
    assert p.client.proxy_peer is p.served.proxy_peer, '2030.5 client on another proxy'

    def describe(iface):
        result, errors = iface.parse_proxy_response(iface._send('DESCRIBE_SERVER', {}), ['server'])
        return result if not errors else {}
    assert wait_for(lambda: describe(p.client).get('ready') is True, 60), f'2030.5 client never ready: {describe(p.client)}'
    return p
