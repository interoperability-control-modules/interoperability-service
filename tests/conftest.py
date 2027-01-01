"""The matrix plugin (gevent patched as in an agent's process, proxy managers reset after each module, the ``matrix``
fixture) and the real-platform matrix's options (``tests/test_e2e_platform.py``).

With ``E2E_PLATFORM=1`` the session is the real-platform matrix's: its external parties run threaded servers (the
SunSpec device, paho), which gevent-patched sockets cannot serve from other threads, so the session is left unpatched
and ``tests/test_e2e_platform.py`` is meant to run on its own (it skips if an agent import has patched it anyway)."""
import os

import pytest

pytest_plugins = ['presentation_service.testing.plugin']


@pytest.hookimpl(tryfirst=True)
def pytest_configure(config):
    if os.environ.get('E2E_PLATFORM') == '1':
        from presentation_service.testing.plugin import SKIP_PATCH
        config.stash[SKIP_PATCH] = True


def pytest_addoption(parser):
    group = parser.getgroup('e2e-platform', 'real-platform matrix (tests/test_e2e_platform.py, E2E_PLATFORM=1)')
    group.addoption('--e2e-keep', action='store_true',
                    help='leave the platform and the containers running afterwards and print VOLTTRON_HOME')
    group.addoption('--e2e-mode', action='append', choices=('default', 'rtc'),
                    help='run only this mode (repeatable); default: both, the RTC agent\'s where its stack is importable')
    group.addoption('--e2e-poll-interval', type=float, default=2.0, help='the devices\' poll interval in seconds')
    group.addoption('--e2e-persistent', action='store_true',
                    help='force persistent IPC connections to every proxy (the interfaces default to this)')
    group.addoption('--e2e-per-message', action='store_true',
                    help='force one IPC connection per message to every proxy (the pre-2026-10-22 behaviour)')
    group.addoption('--e2e-sequential', action='store_true',
                    help='all matrix bridges at once and one path at a time (the pre-2026-10-23 behaviour)')


@pytest.hookimpl(trylast=True)
def pytest_collection_modifyitems(config, items):
    """Record which real-platform paths survived -k and other deselection, so each round runs only those."""
    from e2e_platform.rounds import SELECTED
    config.stash[SELECTED] = {(item.callspec.params['e2e_mode'], item.callspec.params['path']) for item in items
                              if hasattr(item, 'callspec') and 'e2e_round' in item.callspec.params}
