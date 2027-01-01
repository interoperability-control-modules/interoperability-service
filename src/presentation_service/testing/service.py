"""The interoperability service in-process for the matrix: its configuration (the bundled cases, the served devices
as their own formats, a canonical resource per device and an OpenFMB reading and control alias each) and the service
itself with VOLTTRON stubbed.

The served devices' formats are generated with ``served=True`` (an outstation's inputs and a server's downward
resources are then written by the platform); the client ones are as the discovery tools write them."""
import json
from importlib import resources
from types import SimpleNamespace
from unittest import mock

import presentation_service.agent as service_module
from presentation_service.discovery import ieee2030_5 as mirror_gen
from presentation_service.discovery.device_formats import dnp3_device_transforms, resource_mappings

from .naming import (CLIENT_FORMAT, DEVICES, DNP3_CASE, MRID, OPENFMB_FAMILY, RTC_FORMAT, RTC_IDENTITY, RTC_UAI, SERVED_FORMAT,
                     SUNSPEC_CASE, device_topic, openfmb_alias, uai)
from .stimulus import RTC_STATUS_TOPIC


def service_config(dnp3_names, rtc=False):
    """The service's configuration for both cases; returns it and the 2030.5 mirror rows."""
    sunspec_case = json.loads((SUNSPEC_CASE / 'presentation_config.json').read_text())
    dnp3_case = json.loads((DNP3_CASE / 'presentation_config.json').read_text())
    formats = {**sunspec_case['formats'], **dnp3_case['formats'], SERVED_FORMAT['DNP3']: dnp3_case['formats'][CLIENT_FORMAT['DNP3']]}
    transforms = sunspec_case['transforms'] + dnp3_case['transforms'] + \
        dnp3_device_transforms(SERVED_FORMAT['DNP3'], dnp3_names, scaling='service', served=True).definitions
    registry = mirror_gen.load_registry(SUNSPEC_CASE / 'presentation_config.json')
    mirror = mirror_gen.discover_mirror(registry, 'fake_sunspec_pv')
    for fmt, served in ((CLIENT_FORMAT['2030.5'], False), (SERVED_FORMAT['2030.5'], True)):
        fragment = mirror_gen.presentation_fragment(fmt, mirror, 'unused', ['unused'], served=served)
        formats.update(fragment['formats'])
        transforms += fragment['transforms']
    mappings = []
    for protocol in DEVICES:
        family = OPENFMB_FAMILY[protocol]
        for role, fmt in (('client', CLIENT_FORMAT[protocol]), ('served', SERVED_FORMAT[protocol])):
            aliases = {}
            for kind in ('reading', 'control'):
                aliases[f'openfmb_{kind}'] = {'format': f'openfmb.{family}.{kind}', 'encoding': 'protobuf',
                                              'parameters': {'mrid': MRID[(protocol, role)], 'name': f'{protocol} {role}'},
                                              'uai': openfmb_alias(protocol, role, kind)}
            mappings += resource_mappings(fmt, device_topic(protocol, role), uai(protocol, role), aliases)
    if rtc:
        mappings.append({'uai': RTC_UAI, 'resource_type': 'canonical',
                         'resource': {'data_format': RTC_FORMAT, 'owner': RTC_IDENTITY, 'publication_topic': RTC_STATUS_TOPIC}})
        for kind in ('reading', 'control'):
            mappings.append({'uai': openfmb_alias('RTC', 'rtc', kind), 'resource_type': 'alias',
                             'resource': {'data_format': f'openfmb.ess.{kind}', 'owner': RTC_IDENTITY, 'references': RTC_UAI,
                                          'encoding': 'protobuf', 'parameters': {'mrid': MRID[('RTC', 'rtc')], 'name': 'RTC agent'}}})
    return {'formats': formats, 'transforms': transforms, 'mappings': mappings}, mirror_gen.registry_rows(mirror)


def start_service(config):
    """The presentation service in-process, VOLTTRON stubbed, on the bundled definitions plus ``config``'s."""
    class FakeConfig:
        def set_default(self, *a):
            pass

        def subscribe(self, *a, **k):
            pass
    with mock.patch.object(service_module.Agent, '__init__', lambda self, **kw: setattr(self, 'vip', SimpleNamespace(config=FakeConfig()))):
        service = service_module.PresentationService()
    root = resources.files('presentation_service')
    service.configure_main(None, 'NEW', {'formats': {**service._load_bundled_formats(root.joinpath('formats')), **config['formats']},
                                         'transforms': service._load_bundled_definitions(root.joinpath('transforms')) + config['transforms'],
                                         'mappings': config['mappings']})
    return service
