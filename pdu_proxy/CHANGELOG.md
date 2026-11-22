# Changelog

## 0.1.0 (2026-11-22)
- First version: TCP relay, JSONL + MQTT chunk log, PDU-side logging when Seresco is unreachable.

## 0.2.0 (2026-11-22)
- Decode the unit read replies; publish per-unit sensors via MQTT discovery (pdu_proxy/<serial>/state) and every register (pdu_proxy/<serial>/registers, /share/pdu_proxy/regs_<serial>.jsonl).
- 0.2.1: keep the merged register cache in /data (setpoints only come with the occasional full read), daily regs_<serial>_<date>.jsonl, publish restored state at start.
- 0.2.2: room SP = effective 37.19; occupied 37.0 / unoccupied 37.17 SPs; blower speed 7.1, OA damper 7.4.
- 0.2.3: 37.19 named Room Temperature Target (ramps ~1 F per report toward the active occ/unocc setpoint).

## 0.3.0 (2026-11-22)
- Register map from Seresco Modbus NE 6.17.0 (groups = Modbus blocks, index = number - 1). Adds refrigerant pressures/temps, modulated heat, head pressure, unoccupied/active humidity SPs, status enums (room humidity / room temperature / supply air), relay binary sensors (blower, compressor, reheat, A/C valve, pump down, heat recovery pump, condenser fan, OA damper, heat stages) and Occupied.
