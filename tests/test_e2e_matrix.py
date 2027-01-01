"""Telemetry and control between every ordered pair of SunSpec, DNP3, IEEE 2030.5 and OpenFMB, end to end, in process.

The Modbus, DNP3 and 2030.5 driver interfaces in both roles (each pair through one real proxy subprocess), the MQTT
proxy with paho mocked, this service's registry and chains, and the matrix itself standing in for the service's
DeviceWriter (``presentation_service.testing.matrix``; the Resource Bridge and the Message Bus Adapter run the same paths
with their own writers). One test per path, in the matrix's order: the paths share the parties' state. Skipped when
the driver stack, the three proxies or protobuf are missing. About a minute.
"""
import pytest

from presentation_service.testing.paths import matrix_paths


@pytest.mark.parametrize('path', matrix_paths(), ids=str)
def test_path(matrix, path):
    result = matrix.run_path(path)
    assert result.ok, result.line()
