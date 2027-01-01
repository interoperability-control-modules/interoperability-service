"""What the matrix's paths carry: a system meter reading (W, Hz) and an enabled active power limit (percent of WMax),
and the real-time control agent's settings and topics."""
from presentation_service.discovery.device_formats import dnp3_scaling

W, HZ = 4321, 60
LIMIT_PCT = 50
AO_87_RAW = round(LIMIT_PCT / dnp3_scaling('AO_87')[0])     # the 1815.2 profile gives AO_87 a 0.1 multiplier: tenths of a percent
RESET_PCT = 99                                              # a distinct 2030.5 limit to move to before each control path
PIN = 111115                                                # the 2030.5 client's registration PIN

# The RTC agent: controls reach it on RTC_CONTROL_TOPIC (one sub-topic per source) through a Resource Bridge bus end; it
# publishes its status on RTC_STATUS_TOPIC and its modes' parameters on RTC_MODES_TOPIC. Its fake storage of
# RTC_CAPACITY_KW follows an RTC_W setpoint at RTC_SOC percent state of charge; the 50 % limit is 5 kW.
RTC_CONTROL_TOPIC, RTC_STATUS_TOPIC, RTC_MODES_TOPIC = 'rtc/matrix/control', 'rtc/matrix/status', 'rtc/matrix/modes'
RTC_CAPACITY_KW, RTC_W, RTC_SOC = 10.0, W, 50.0


def rtc_modes(w_setpoint_kw: float = RTC_W / 1000) -> list[dict]:
    """The agent's two modes: a charge/discharge schedule at the setpoint and an Active Power Limit that starts
    disabled at 100 %, so that every control path has a limit to enable."""
    return [{'name': 'schedule', 'class_name': 'ChargeDischargeStorage', 'priority': 2, 'WSpt': w_setpoint_kw},
            {'name': 'limit', 'class_name': 'ActivePowerLimit', 'priority': 1, 'enabled': False, 'LimWMax': 100.0}]
