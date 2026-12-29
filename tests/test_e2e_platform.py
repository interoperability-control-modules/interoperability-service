"""The outside-in matrix on a real VOLTTRON platform with independent external parties (see e2e_platform/matrix.py).

One test per path, in each mode: ``default`` (the 24 paths between SunSpec, DNP3, IEEE 2030.5 and OpenFMB) and ``rtc``
(the same platform with the real-time control agent installed, and its eight paths). The stack comes up once per mode
through a chain of session fixtures (work directory, external parties, platform); the paths run as rounds against that
shared state (``e2e_platform/rounds.py``): one fixture instance per round runs the round once, with only the paths
still selected after ``-k``, and each path's test asserts its own entry. Docker container names are fixed, so runs must
not overlap.

    E2E_PLATFORM=1 pytest tests/test_e2e_platform.py -k "default and telemetry-SunSpec-to-DNP3"

Options (``tests/conftest.py``): ``--e2e-mode default|rtc`` (repeatable; both by default), ``--e2e-keep`` (leave the
platform and the containers running and print VOLTTRON_HOME), ``--e2e-poll-interval``, ``--e2e-persistent``,
``--e2e-per-message``, ``--e2e-sequential``; ``--basetemp`` places the work directories (VOLTTRON_HOME, configuration
files, certificates, the Go server's traffic capture, the parties' logs, ``resource_bridge_reports.log`` and
``e2e.log``).

Needs Docker with the sep2server:e2e, inverterclient:e2e, eclipse-mosquitto:2 and IEEE 1815.2 test tool images, the
driver stack, this service, the Resource Bridge and the Message Bus Adapter (and for ``rtc`` the RTC agent, PyJulia
and ``CEE_APP_PATH``) installed in this venv, and the platform's command-line tools; skipped otherwise. Takes about 13
minutes per mode, so it is opt-in: set E2E_PLATFORM=1.
"""
import importlib.util
import logging
import os
import shutil
import subprocess
import sys
import threading
from importlib import metadata
from pathlib import Path

import pytest

if os.environ.get('E2E_PLATFORM') != '1':
    pytest.skip('set E2E_PLATFORM=1 to run the real-platform matrix', allow_module_level=True)
for module in ('volttron.driver.interfaces.modbus.modbus', 'volttron.driver.interfaces.dnp3.dnp3', 'volttron.driver.interfaces.ieee2030_5.ieee2030_5',
               'protocol_proxy.protocol.mqtt', 'resource_bridge.agent', 'bus_adapter.agent', 'protocol_proxy.protocol.modbus.testing', 'paho.mqtt.client', 'google.protobuf',
               'volttrontesting.platform_cli', 'volttrontesting.waiting'):
    # Found, not imported: importing an agent module gevent-patches the process (see e2e_mode).
    if importlib.util.find_spec(module) is None:
        pytest.skip(f'{module} is not installed', allow_module_level=True)
if not shutil.which('docker') or not all((Path(sys.executable).parent / exe).exists() for exe in ('volttron', 'vctl')):
    pytest.skip('docker and the VOLTTRON platform tools are required', allow_module_level=True)
for image in ('sep2server:e2e', 'inverterclient:e2e', 'eclipse-mosquitto:2', 'ieee-std-1815-2-test-tool-backend-dev:latest'):
    if subprocess.run(['docker', 'image', 'inspect', image], capture_output=True).returncode != 0:
        pytest.skip(f'docker image {image} is missing', allow_module_level=True)

from e2e_platform.matrix import PlatformMatrix, PlatformOptions                 # noqa: E402
from e2e_platform.rounds import MODES, SELECTED, plan                           # noqa: E402
from e2e_platform.volttron_platform import UNPUBLISHED                          # noqa: E402

ITEM_TIMEOUT = 3600         # seconds for one test, including a mode's bring-up or tear-down when it falls to it
if importlib.util.find_spec('pytest_timeout') is not None:
    pytestmark = pytest.mark.timeout(ITEM_TIMEOUT)


def _gevent_patched() -> bool:
    monkey = sys.modules.get('gevent.monkey')
    return monkey is not None and monkey.is_module_patched('socket')


def _installed(distribution: str) -> bool:
    try:
        metadata.distribution(distribution)
        return True
    except metadata.PackageNotFoundError:
        return False


def pytest_generate_tests(metafunc):
    if 'e2e_round' not in metafunc.fixturenames:
        return
    config = metafunc.config
    modes = config.getoption('--e2e-mode') or list(MODES)
    combos = []
    for mode in MODES:
        if mode not in modes:
            continue
        for rnd in plan(mode, sequential=config.getoption('--e2e-sequential')):
            combos += [pytest.param(mode, rnd, path, id=f'{mode}-{path}') for path in rnd.paths]
    # Session scope: one instance per mode and per round (the same Round object for every path of a round).
    metafunc.parametrize(['e2e_mode', 'e2e_round', 'path'], combos, indirect=['e2e_mode', 'e2e_round'], scope='session')


def _terminal(config, line):
    reporter = config.pluginmanager.get_plugin('terminalreporter')
    if reporter is not None:
        reporter.write_line(line)
    else:
        print(line)


@pytest.fixture(scope='session', autouse=True)
def _watchdog():
    """Without pytest-timeout, a stuck run still ends: the session gets ITEM_TIMEOUT per mode, then the process exits."""
    if importlib.util.find_spec('pytest_timeout') is not None:
        yield
        return
    timer = threading.Timer(len(MODES) * ITEM_TIMEOUT, lambda: (print('e2e watchdog: session timed out', flush=True), os._exit(3)))
    timer.daemon = True
    timer.start()
    yield
    timer.cancel()


@pytest.fixture(scope='session')
def e2e_mode(request):
    mode = request.param
    if _gevent_patched():
        pytest.skip('this session is gevent-patched (an agent module was imported); the external parties\' threaded servers '
                    'need plain sockets: run E2E_PLATFORM=1 pytest tests/test_e2e_platform.py on its own')
    missing = [d for d in UNPUBLISHED if d != 'interop-cm-realtime-control' and not _installed(d)]
    if missing:
        pytest.skip(f'install {", ".join(missing)} in this environment (not published; vctl installs the environment\'s copy)')
    if mode == 'rtc':
        for module in ('rt_control', 'julia'):
            if importlib.util.find_spec(module) is None:
                pytest.skip(f'{module} is not installed (the rtc mode)')
        if not _installed('interop-cm-realtime-control'):
            pytest.skip('install interop-cm-realtime-control in this environment for the rtc mode')
        app = os.environ.get('CEE_APP_PATH')
        if not app or not Path(app).is_dir():
            pytest.skip('set CEE_APP_PATH to the CtrlEvalEngine app directory for the rtc mode')
    return mode


@pytest.fixture(scope='session')
def e2e_options(request, e2e_mode):
    o = request.config.getoption
    return PlatformOptions(rtc=e2e_mode == 'rtc', poll_interval=o('--e2e-poll-interval'), persistent=o('--e2e-persistent'),
                           per_message=o('--e2e-per-message'), sequential=o('--e2e-sequential'))


@pytest.fixture(scope='session')
def e2e_work(tmp_path_factory, e2e_mode):
    """The mode's work directory, with every log record of the run in ``e2e.log`` there."""
    work = tmp_path_factory.mktemp(f'e2e-platform-{e2e_mode}', numbered=True)
    handler = logging.FileHandler(work / 'e2e.log')
    handler.setFormatter(logging.Formatter('%(asctime)s %(name)s %(levelname)s %(message)s'))
    root = logging.getLogger()
    root.addHandler(handler)
    if root.level > logging.INFO or root.level == logging.NOTSET:
        root.setLevel(logging.INFO)
    yield work
    root.removeHandler(handler)
    handler.close()


@pytest.fixture(scope='session')
def e2e_parties(request, e2e_work, e2e_options):
    """The external parties (mosquitto and the OpenFMB participant, the SunSpec device and master, the reference
    outstation, the Go 2030.5 server); stopped afterwards unless --e2e-keep."""
    matrix = PlatformMatrix(e2e_work, e2e_options)
    try:
        matrix.start_external()
    except BaseException:
        matrix.stop_external()
        raise
    yield matrix
    if request.config.getoption('--e2e-keep'):
        _terminal(request.config, f'e2e: external parties left running; work directory {e2e_work}')
    else:
        matrix.stop_external()


@pytest.fixture(scope='session')
def e2e_platform(request, e2e_parties):
    """The platform with its agents, configured and observed to carry a first reading; shut down afterwards (with the
    Go DER client) unless --e2e-keep."""
    matrix = e2e_parties
    try:
        matrix.start_platform()
    except BaseException:
        logging.getLogger('e2e').error(f'platform bring-up failed:\n{matrix.log_tail(80)}')
        if not request.config.getoption('--e2e-keep'):
            matrix.stop_platform()
        raise
    yield matrix
    if request.config.getoption('--e2e-keep'):
        _terminal(request.config, f'e2e: platform left running; VOLTTRON_HOME={matrix.platform.home}')
    else:
        matrix.stop_platform()


@pytest.fixture(scope='session')
def e2e_round(request, e2e_platform):
    """Runs its round once, with the round's paths that are still selected; ``{path: PathResult}``."""
    rnd = request.param
    wanted = {path for mode, path in request.config.stash.get(SELECTED, set()) if mode == rnd.mode}
    return e2e_platform.run_round(rnd, wanted)


def test_path(request, e2e_platform, e2e_round, path):
    result = e2e_round.get(path)
    assert result is not None, f'{path.id} was not run in its round'
    print(result.line())
    if not result.ok:
        request.node.add_report_section('call', 'platform log', e2e_platform.log_tail(60))
        log = e2e_platform.work / 'e2e.log'
        if log.exists():
            request.node.add_report_section('call', 'e2e log', '\n'.join(log.read_text(errors='replace').splitlines()[-40:]))
    assert result.ok, result.line()
