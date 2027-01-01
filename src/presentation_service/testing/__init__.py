"""Shared end-to-end test code for the interoperability service and the agents that run its matrix.

``naming``, ``paths`` and ``stimulus`` are light (no driver stack); the rest needs the ``e2e`` extra and the modular
driver stack: ``parties`` (SunSpec, DNP3 and IEEE 2030.5 through their real interfaces and proxies), ``standins``
(the OpenFMB broker and the VOLTTRON bus), ``service`` (the service in-process), ``writers``, ``agents`` (the RTC
agent and the Message Bus Adapter), ``matrix`` (the matrix and its ``run_path`` / ``run_round`` API) and ``plugin``
(an opt-in pytest plugin with the ``matrix`` fixture). The bundled integration cases are package data under ``cases``.
"""
