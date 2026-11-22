"""PDU Proxy: transparent TCP relay with chunk logging (2026-11-22).

PDU -> HA:listen_port -> upstream_host:upstream_port (Seresco). Bytes are passed through
unchanged in both directions. Every chunk read is logged as one JSON line in
/share/pdu_proxy/YYYY-MM-DD.jsonl and published to MQTT <topic>/raw:
  {"t": epoch, "conn": n, "peer": "ip:port", "dir": "up"|"down", "n": len, "hex": "..."}
up = PDU -> server, down = server -> PDU. If the server can't be reached the PDU side is
still read and logged (dir "up", "upstream": false) so its reports aren't lost.
"""
import asyncio, json, os, time, glob, urllib.request

OPTS = json.load(open("/data/options.json"))
LOG_DIR = "/share/pdu_proxy"
os.makedirs(LOG_DIR, exist_ok=True)
TOPIC = OPTS.get("mqtt_topic", "pdu_proxy")
mqttc = None


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def mqtt_setup():
    global mqttc
    tok = os.environ.get("SUPERVISOR_TOKEN")
    if not tok:
        return
    try:
        req = urllib.request.Request("http://supervisor/services/mqtt", headers={"Authorization": "Bearer " + tok})
        cfg = json.load(urllib.request.urlopen(req, timeout=10))["data"]
        import paho.mqtt.client as mqtt
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="pdu_proxy")
        if cfg.get("username"):
            c.username_pw_set(cfg["username"], cfg.get("password"))
        c.will_set(TOPIC + "/status", "offline", retain=True)
        c.connect(cfg["host"], int(cfg.get("port", 1883)), 60)
        c.loop_start()
        c.publish(TOPIC + "/status", "online", retain=True)
        mqttc = c
        log("mqtt connected", cfg["host"])
    except Exception as e:
        log("mqtt unavailable:", e)


def record(rec):
    line = json.dumps(rec, separators=(",", ":"))
    with open(os.path.join(LOG_DIR, time.strftime("%Y-%m-%d") + ".jsonl"), "a") as f:
        f.write(line + "\n")
    if mqttc:
        mqttc.publish(TOPIC + "/raw", line)


def prune():
    keep = time.time() - OPTS.get("keep_days", 14) * 86400
    for p in glob.glob(os.path.join(LOG_DIR, "*.jsonl")):
        if os.path.getmtime(p) < keep:
            os.remove(p)


conn_no = 0

# ---- decoder (see README "Protocol") ----
MAGIC = b"\x70\x83\x9e"
TLEN = {0x01: 1, 0x02: 1, 0x03: 2, 0x04: 2, 0x05: 4, 0x06: 2, 0x09: 2, 0x0a: 4, 0x0b: 4, 0x0c: 4, 0x0e: 2, 0x10: 6, 0x12: 4}
UNITS = {}      # serial -> {"regs": {"g.i": value}, "t": last report, "ip": peer ip}
IP_SERIAL = {}  # peer ip -> serial
# Register map: the cloud protocol's groups are the Modbus blocks in Seresco "Modbus NE 6.17.0"
# with index = Modbus number - 1: group 6 = 3x0001.. (x10), 7 = 3x0201.., 9 = 1x0001.. (low byte),
# 37 = 4x0001.. ; status words 14.2 / 25.10 / 26.4 and 16.11 mapped from the WebSentry portal.
SENSORS = [
    # key, name, register, scale, unit, device_class, state_class
    ("return_air_humidity", "Return Air Humidity", "6.0", 0.1, "%", "humidity", "measurement"),
    ("return_air_temperature", "Return Air Temperature", "6.1", 0.1, "°F", "temperature", "measurement"),
    ("supply_air_temperature", "Supply Air Temperature", "6.2", 0.1, "°F", "temperature", "measurement"),
    ("outdoor_air_temperature", "Outdoor Air Temperature", "6.3", 0.1, "°F", "temperature", "measurement"),
    ("pool_water_in_temperature", "Pool Water In Temperature", "6.4", 0.1, "°F", "temperature", "measurement"),
    ("pool_water_out_temperature", "Pool Water Out Temperature", "6.5", 0.1, "°F", "temperature", "measurement"),
    ("refrigerant_high_pressure", "Refrigerant High Pressure", "6.6", 0.1, "psi", "pressure", "measurement"),
    ("refrigerant_low_pressure", "Refrigerant Low Pressure", "6.7", 0.1, "psi", "pressure", "measurement"),
    ("evaporator_temperature", "Evaporator Temperature", "6.8", 0.1, "°F", "temperature", "measurement"),
    ("suction_temperature", "Suction Temperature", "6.9", 0.1, "°F", "temperature", "measurement"),
    ("superheat", "Superheat", "6.10", 0.1, "°F", None, "measurement"),
    ("discharge_temperature", "Discharge Temperature", "6.16", 0.1, "°F", "temperature", "measurement"),
    ("modulated_heat", "Modulated Heat", "7.0", 1, "%", None, "measurement"),
    ("blower_speed", "Blower Speed", "7.1", 1, "%", None, "measurement"),
    ("head_pressure_control", "Head Pressure Control", "7.2", 1, "%", None, "measurement"),
    ("outdoor_air_damper", "Outdoor Air Damper", "7.4", 1, "%", None, "measurement"),
    ("room_temperature_setpoint", "Room Temperature Target", "37.19", 1, "°F", "temperature", None),  # ramps ~1 °F/report toward the occ/unocc SP
    ("occupied_room_temperature_setpoint", "Occupied Room Temperature Setpoint", "37.0", 1, "°F", "temperature", None),
    ("unoccupied_room_temperature_setpoint", "Unoccupied Room Temperature Setpoint", "37.17", 1, "°F", "temperature", None),
    ("humidity_setpoint", "Occupied Humidity Setpoint", "37.1", 1, "%", "humidity", None),
    ("unoccupied_humidity_setpoint", "Unoccupied Humidity Setpoint", "37.18", 1, "%", "humidity", None),
    ("humidity_floating_setpoint", "Humidity Setpoint (Active)", "37.13", 1, "%", "humidity", None),
    ("pool_temperature_setpoint", "Pool Temperature Setpoint", "37.2", 1, "°F", "temperature", None),
    ("firmware", "Firmware", "1.1", None, None, None, None),
]
ENUMS = [
    # key, name, register, {value: text}
    ("room_humidity_status", "Room Humidity Status", "25.10", {1: "Idle", 2: "Dehumidifying"}),
    ("room_temperature_status", "Room Temperature Status", "14.2", {1: "Idle", 2: "Lower", 3: "Higher"}),
    ("supply_air_status", "Supply Air Status", "26.4", {1: "Idle", 2: "Cool", 3: "Heat"}),
]
BINARIES = [
    # key, name, register, device_class, on-test ("lo" = group 9 low byte, int = equals)
    ("blower", "Blower", "9.0", "running", "lo"),
    ("compressor", "Compressor", "9.1", "running", "lo"),
    ("reheat_valve", "Reheat Valve", "9.2", "opening", "lo"),
    ("ac_valve", "A/C Valve", "9.3", "opening", "lo"),
    ("pump_down_valve", "Pump Down Valve", "9.4", "opening", "lo"),
    ("heat_recovery_pump", "Heat Recovery Pump", "9.13", "running", "lo"),
    ("condenser_fan", "Condenser Fan", "9.17", "running", "lo"),
    ("outdoor_air_damper_open", "Outdoor Air Damper Open", "9.18", "opening", "lo"),
    ("heat_stage_1", "Heat Stage 1", "9.21", "heat", "lo"),
    ("heat_stage_2", "Heat Stage 2", "9.22", "heat", "lo"),
    ("occupied", "Occupied", "16.11", "occupancy", 2),
]
announced = set()


def parse_frames(buf):
    """Pop complete frames off the front of buf (bytearray); return list of bodies."""
    out = []
    while True:
        i = buf.find(MAGIC)
        if i < 0:
            del buf[:max(0, len(buf) - 2)]
            return out
        if i:
            del buf[:i]
        if len(buf) < 7:
            return out
        n = int.from_bytes(buf[5:7], "big")
        if len(buf) < 7 + n:
            return out
        out.append(bytes(buf[7:7 + n]))
        del buf[:7 + n]


def parse_read_reply(body, regs):
    i = 1
    while i + 3 <= len(body):
        g, x, t = body[i], body[i + 1], body[i + 2]
        i += 3
        if t == 0x07:
            n = body[i]
            v = body[i + 1:i + 1 + n].decode("latin1")
            i += 1 + n
        elif t in TLEN:
            n = TLEN[t]
            v = int.from_bytes(body[i:i + n], "big", signed=(t == 0x06))
            i += n
        else:
            regs["_unparsed"] = body[i - 3:].hex()
            return
        regs[f"{g}.{x}"] = v


def unit_name(serial):
    for part in OPTS.get("unit_names", "").split(","):
        if "=" in part and part.split("=")[0].strip() == str(serial):
            return part.split("=", 1)[1].strip()
    return f"Pool PDU {serial}"


def announce(serial):
    if not mqttc or serial in announced:
        return
    name = unit_name(serial)
    slug = name.lower().replace(" ", "_")
    dev = {"identifiers": [f"pdu_{serial}"], "name": name, "manufacturer": "Seresco", "model": "NE pool dehumidifier",
           "serial_number": str(serial)}
    st = f"{TOPIC}/{serial}/state"
    for key, label, _reg, _sc, unit, dc, sc in SENSORS + [("last_report", "Last Report", None, None, None, "timestamp", None)]:
        cfg = {"name": label, "unique_id": f"pdu_{serial}_{key}", "object_id": f"{slug}_{key}", "state_topic": st,
               "value_template": "{{ value_json.%s }}" % key, "device": dev, "availability_topic": f"{TOPIC}/status"}
        if key not in ("last_report", "firmware"):
            cfg["expire_after"] = 600
        if unit:
            cfg["unit_of_measurement"] = unit
        if dc:
            cfg["device_class"] = dc
        if sc:
            cfg["state_class"] = sc
        if key in ("firmware", "last_report"):
            cfg["entity_category"] = "diagnostic"
        mqttc.publish(f"homeassistant/sensor/pdu_{serial}/{key}/config", json.dumps(cfg), retain=True)
    base = {"state_topic": st, "device": dev, "availability_topic": f"{TOPIC}/status", "expire_after": 600}
    for key, label, _reg, mapping in ENUMS:
        cfg = dict(base, name=label, unique_id=f"pdu_{serial}_{key}", object_id=f"{slug}_{key}",
                   value_template="{{ value_json.%s }}" % key, device_class="enum",
                   options=sorted(set(mapping.values())) + ["Unknown"])
        mqttc.publish(f"homeassistant/sensor/pdu_{serial}/{key}/config", json.dumps(cfg), retain=True)
    for key, label, _reg, dc, _test in BINARIES:
        cfg = dict(base, name=label, unique_id=f"pdu_{serial}_{key}", object_id=f"{slug}_{key}",
                   value_template="{{ value_json.%s }}" % key, payload_on="ON", payload_off="OFF", device_class=dc)
        mqttc.publish(f"homeassistant/binary_sensor/pdu_{serial}/{key}/config", json.dumps(cfg), retain=True)
    announced.add(serial)


def publish_unit(serial, report=None):
    u = UNITS[serial]
    regs = u["regs"]
    state = {"last_report": time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(u["t"]))}
    for key, _l, reg, scale, *_ in SENSORS:
        v = regs.get(reg)
        if v is None:
            continue
        state[key] = round(v * scale, 2) if scale not in (None, 1) and isinstance(v, int) else v
    for key, _l, reg, mapping in ENUMS:
        v = regs.get(reg)
        if v is not None:
            state[key] = mapping.get(v, "Unknown")
    for key, _l, reg, _dc, test in BINARIES:
        v = regs.get(reg)
        if isinstance(v, int):
            on = (v & 0xFF) != 0 if test == "lo" else v == test
            state[key] = "ON" if on else "OFF"
    if mqttc:
        mqttc.publish(TOPIC + "/status", "online", retain=True)  # beats a late last-will from the previous instance
        announce(serial)
        mqttc.publish(f"{TOPIC}/{serial}/state", json.dumps(state), retain=True)
        mqttc.publish(f"{TOPIC}/{serial}/registers", json.dumps({"t": u["t"], "ip": u["ip"], "regs": regs}), retain=True)
    if report:
        with open(os.path.join(LOG_DIR, f"regs_{serial}_{time.strftime('%Y-%m-%d')}.jsonl"), "a") as f:
            f.write(json.dumps({"t": round(u["t"], 1), "regs": report}, separators=(",", ":")) + "\n")


def finish_report(peer, regs):
    ip = peer.split(":")[0]
    serial = regs.get("1.3") or IP_SERIAL.get(ip)
    if not serial or len(regs) < 5:
        return
    IP_SERIAL[ip] = serial
    u = UNITS.setdefault(serial, {"regs": {}})
    u["regs"].update(regs)
    u["t"], u["ip"] = time.time(), ip
    try:
        publish_unit(serial, regs)
        save_cache()
    except Exception as e:
        log("publish failed:", e)


async def pump(reader, writer, conn, peer, direction, upstream_ok=True, regs=None):
    buf = bytearray()
    try:
        while True:
            data = await reader.read(65536)
            if not data:
                break
            rec = {"t": round(time.time(), 3), "conn": conn, "peer": peer, "dir": direction, "n": len(data), "hex": data.hex()}
            if not upstream_ok:
                rec["upstream"] = False
            record(rec)
            if regs is not None:
                try:
                    buf.extend(data)
                    for body in parse_frames(buf):
                        if body[:1] == b"\x02":
                            parse_read_reply(body, regs)
                except Exception as e:
                    log(f"#{conn} decode error: {e}")
            if writer is not None:
                writer.write(data)
                await writer.drain()
    except (ConnectionError, asyncio.IncompleteReadError, OSError) as e:
        log(f"#{conn} {direction} error: {e}")
    finally:
        if writer is not None:
            try:
                writer.close()
            except Exception:
                pass


async def handle(c_reader, c_writer):
    global conn_no
    conn_no += 1
    conn = conn_no
    ip, port = c_writer.get_extra_info("peername")[:2]
    peer = f"{ip}:{port}"
    log(f"#{conn} open from {peer}")
    record({"t": round(time.time(), 3), "conn": conn, "peer": peer, "event": "open"})
    try:
        u_reader, u_writer = await asyncio.wait_for(
            asyncio.open_connection(OPTS["upstream_host"], OPTS["upstream_port"]), timeout=10)
    except Exception as e:
        log(f"#{conn} upstream connect failed: {e}; logging PDU side only")
        record({"t": round(time.time(), 3), "conn": conn, "peer": peer, "event": "upstream_failed", "error": str(e)})
        await asyncio.wait_for(pump(c_reader, None, conn, peer, "up", upstream_ok=False), timeout=600)
        # without the server nothing polls the unit, so there is no register data to publish
        c_writer.close()
        return
    regs = {}
    await asyncio.gather(pump(c_reader, u_writer, conn, peer, "up", regs=regs),
                         pump(u_reader, c_writer, conn, peer, "down"))
    finish_report(peer, regs)
    record({"t": round(time.time(), 3), "conn": conn, "peer": peer, "event": "close"})
    log(f"#{conn} closed")


CACHE = "/data/units.json"


def save_cache():
    tmp = CACHE + ".tmp"
    with open(tmp, "w") as f:
        json.dump({str(k): v for k, v in UNITS.items()}, f)
    os.replace(tmp, CACHE)


def restore_cache():
    """Regular reports carry ~150 registers; the full read (~730, incl. setpoints) only comes
    now and then, so the merged register set is kept in /data across restarts."""
    try:
        with open(CACHE) as f:
            for k, v in json.load(f).items():
                UNITS[int(k)] = v
                IP_SERIAL[v.get("ip", "")] = int(k)
                log(f"restored {len(v['regs'])} registers for {k}")
    except FileNotFoundError:
        seed = os.path.join(LOG_DIR, "seed_units.json")
        if os.path.exists(seed):
            with open(seed) as f:
                for k, v in json.load(f).items():
                    UNITS[int(k)] = v
                    IP_SERIAL[v.get("ip", "")] = int(k)
            log(f"seeded {len(UNITS)} units from {seed}")
    except Exception as e:
        log("cache restore failed:", e)


async def main():
    mqtt_setup()
    prune()
    restore_cache()
    for serial in UNITS:
        try:
            publish_unit(serial)
        except Exception as e:
            log("publish failed:", e)
    srv = await asyncio.start_server(handle, "0.0.0.0", OPTS["listen_port"])
    log(f"listening on :{OPTS['listen_port']} -> {OPTS['upstream_host']}:{OPTS['upstream_port']}, logs {LOG_DIR}")
    async with srv:
        while True:
            await asyncio.sleep(3600)
            prune()

asyncio.run(main())
