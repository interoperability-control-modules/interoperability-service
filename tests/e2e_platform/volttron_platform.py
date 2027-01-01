"""A real VOLTTRON platform (ZMQ, auth on) in a fresh VOLTTRON_HOME, run from this venv.

Built on volttron-testing's ``PlatformCLI`` (start, vctl install/config store, shutdown). The platform records the
environment in a poetry project; the project leaves out the dnp3py packages, whose git and path sources poetry cannot
reconcile, which is harmless: agents import from this venv regardless.

The agents are installed by distribution name: ``vctl install <name>`` takes the copy installed in this environment,
else the package index's. This service, the Resource Bridge, the Message Bus Adapter and the RTC agent must be
installed in the environment (as editable checkouts, for instance), so the platform runs the code under test."""
from pathlib import Path

from volttrontesting.configs import AgentSpec
from volttrontesting.platform_cli import PlatformCLI, PlatformError    # noqa: F401  (PlatformError re-exported)

from presentation_service.testing.naming import RTC_IDENTITY

# Unlockable git/path sources and volttron-testing itself: PlatformCLI writes the platform's poetry project from every
# distribution in this environment, and a test library's requirements (docker, pytest-timeout, ...) have no place in the
# platform's lock (interoperability-service #9, volttron-testing #89). The RTC agent stays in: it is installed by
# distribution name, which poetry resolves from the project's path dependency (it no longer pins classic VOLTTRON).
EXCLUDED = ('protocol-proxy-dnp3', 'dnp3py', 'volttron-lib-dnp3-driver', 'volttron-testing')

# Exact distribution names, never short ones a package index could resolve to something else.
AGENTS = [AgentSpec('volttron-platform-driver', 'platform.driver', 'driver'),
          AgentSpec('interop-cm-presentation-service', 'platform.presentation', 'interop'),
          AgentSpec('interop-cm-resource-bridge', 'platform.resource_bridge', 'resource_bridge'),
          AgentSpec('interop-cm-message-bus-adapter', 'platform.bus_adapter', 'bus_adapter')]
RTC_AGENT = AgentSpec('interop-cm-realtime-control', RTC_IDENTITY, 'rtc')     # the real-time control agent (rtc mode)
UNPUBLISHED = ('interop-cm-presentation-service', 'interop-cm-resource-bridge', 'interop-cm-message-bus-adapter',
               'interop-cm-realtime-control')


class Platform(PlatformCLI):
    def __init__(self, home: Path, instance_name: str = 'der-e2e'):
        super().__init__(home, instance_name, exclude=EXCLUDED)

    def start(self, timeout: float = 900.0):
        return super().start(timeout)

    def install_all(self, log=print, include_rtc=False):
        self.install(AGENTS + ([RTC_AGENT] if include_rtc else []), log)

    def store_all(self, entries, log=print):
        for entry in entries:
            self.store_config(entry.identity, entry.name, entry.path, csv=(entry.kind == 'csv'))
        log(f'stored {len(entries)} configuration entries')
