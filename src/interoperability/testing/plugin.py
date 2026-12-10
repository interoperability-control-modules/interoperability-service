"""Pytest plugin for the in-process matrix. Opt in from a conftest at the top of the test tree:

    pytest_plugins = ["interoperability.testing.plugin"]

It is not registered as a pytest11 entry point because it gevent-patches the test process and the ``matrix`` fixture
pulls in the driver stack; install the ``e2e`` extra for what it needs. What it provides:

* at configuration, the process is patched as an agent's process is (:func:`patch_like_an_agent`), so waits are
  cooperative and do not block the proxy manager's gevent server (a conftest may set :data:`SKIP_PATCH`);
* after each test module, every protocol proxy manager the module started is stopped and forgotten
  (``GeventProtocolProxyManager.reset()``), so one module's proxies cannot answer the next one's;
* ``matrix_options``, a module-scoped fixture to override with the module's
  :class:`~interoperability.testing.paths.MatrixOptions` (the default is the direct writer, harness OpenFMB, no RTC);
* ``matrix``, the module's :class:`~interoperability.testing.matrix.Matrix`, started once and closed after the
  module; skips the module when the driver stack (or, for the RTC agent, PyJulia and ``CEE_APP_PATH``) is missing.

A consumer's test module then parametrizes over the paths, in their order:

    @pytest.fixture(scope='module')
    def matrix_options():
        return MatrixOptions(writer='resource_bridge', openfmb='bus')

    @pytest.mark.parametrize('path', matrix_paths(), ids=str)
    def test_path(matrix, path):
        result = matrix.run_path(path)
        assert result.ok, result.line()
"""
from pathlib import Path

import pytest

from .paths import MatrixOptions, matrix_paths      # noqa: F401  (re-exported for test modules)

# What volttron.client patches in an agent's process, plus time so a test's waits let agents and gevent servers run.
AGENT_PATCHES = ('ssl', 'socket', 'os', 'subprocess', 'time')

# The modules the in-process matrix needs; the module is skipped when one is missing.
MATRIX_MODULES = ('volttron.driver.interfaces.modbus.modbus', 'volttron.driver.interfaces.dnp3.dnp3',
                  'volttron.driver.interfaces.ieee2030_5.ieee2030_5', 'protocol_proxy.protocol.modbus',
                  'protocol_proxy.protocol.dnp3', 'protocol_proxy.protocol.ieee2030_5', 'protocol_proxy.protocol.mqtt',
                  'dnp3.outstation', 'google.protobuf', 'cryptography', 'volttrontesting.waiting')
BRIDGE_MODULES = ('resource_bridge.agent',)
BUS_MODULES = ('resource_bridge.agent', 'bus_adapter.agent')
RTC_MODULES = ('rt_control.agent', 'julia')


def patch_like_an_agent() -> None:
    """Gevent-patch this process as an agent's process is patched (``ssl``, ``socket``, ``os``, ``subprocess``), plus
    ``time``. Threads stay real threads. Does nothing without gevent."""
    try:
        from gevent import monkey
    except ImportError:
        return
    for name in AGENT_PATCHES:
        if not monkey.is_module_patched(name):
            getattr(monkey, f'patch_{name}')()


# Set to True in a conftest's (tryfirst) pytest_configure to leave the session unpatched at configuration, for a session
# whose tests run threaded servers on sockets made in the main thread (the service's real-platform matrix); the
# ``matrix`` fixture still patches before it starts.
SKIP_PATCH = pytest.StashKey[bool]()


def pytest_configure(config):
    if not config.stash.get(SKIP_PATCH, False):
        patch_like_an_agent()


@pytest.fixture(scope='module', autouse=True)
def _reset_protocol_proxies():
    yield
    try:
        from protocol_proxy.manager.gevent import GeventProtocolProxyManager
    except ImportError:
        return
    GeventProtocolProxyManager.reset()


def matrix_skips(options: MatrixOptions) -> None:
    """Skip (``pytest.importorskip``) unless everything ``options`` needs is importable."""
    needed = MATRIX_MODULES + (BRIDGE_MODULES if options.writer == 'resource_bridge' else ()) + \
        (BUS_MODULES if options.openfmb == 'bus' else ()) + (RTC_MODULES if options.rtc else ())
    for module in dict.fromkeys(needed):
        pytest.importorskip(module)
    if options.rtc:
        from .naming import cee_app_path
        app = cee_app_path()
        if app is None or not Path(app).is_dir():
            pytest.skip('set CEE_APP_PATH to the CtrlEvalEngine app directory to run the RTC agent')


@pytest.fixture(scope='module')
def matrix_options() -> MatrixOptions:
    return MatrixOptions()


@pytest.fixture(scope='module')
def matrix(matrix_options, tmp_path_factory):
    matrix_skips(matrix_options)
    patch_like_an_agent()           # a no-op unless the session was left unpatched (SKIP_PATCH)
    from .matrix import Matrix
    m = Matrix(tmp_path_factory.mktemp(f'matrix-{matrix_options.id}'), matrix_options)
    try:
        m.start()
    except BaseException:
        m.close()
        raise
    yield m
    m.close()
