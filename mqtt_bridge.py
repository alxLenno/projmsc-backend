"""Resilient zero-dependency MQTT 3.1.1 bridge between the FastAPI backend and ESP32-S3 cab terminals.

Speaks the exact topic hierarchy defined in prototype_esp32s3/src/journey_sync.cpp:
  - uon/cab/nav/dispatch       (Backend -> ESP32-S3) Ride requests
  - uon/cab/nav/passenger_msg  (Backend -> ESP32-S3) Passenger SMS replies
  - uon/cab/nav/payment        (Backend -> ESP32-S3) Receipt-only M-PESA Till confirmations
  - uon/cab/nav/hazards/<id>   (Bidirectional, retained) Nairobi roadblocks / hazards
  - uon/cab/nav/status         (ESP32-S3 -> Backend) S1_START / TRIP_CONFIRMED events
  - uon/cab/nav/dropoff        (ESP32-S3 -> Backend) S3 400m geofence drop-off & fare
  - uon/cab/nav/sos            (ESP32-S3 -> Backend) S4 emergency distress beacons
  - uon/cab/nav/comms          (ESP32-S3 -> Backend) Driver outgoing SMS_TEXT / CALL_START / CALL_END
"""

from __future__ import annotations

import json
import queue
import random
import socket
import struct
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

from database import DispatchDB, generate_mpesa_receipt


TOPIC_DISPATCH = "uon/cab/nav/dispatch"
TOPIC_PASSENGER_MSG = "uon/cab/nav/passenger_msg"
TOPIC_PAYMENT = "uon/cab/nav/payment"
TOPIC_HAZARDS_PREFIX = "uon/cab/nav/hazards/"
TOPIC_STATUS = "uon/cab/nav/status"
TOPIC_DROPOFF = "uon/cab/nav/dropoff"
TOPIC_SOS = "uon/cab/nav/sos"
TOPIC_COMMS = "uon/cab/nav/comms"
TOPIC_CANCEL = "uon/cab/nav/cancel"
TOPIC_HISTORY = "uon/cab/nav/history/request"


def _encode_rem_len(length: int) -> bytes:
    out = bytearray()
    while True:
        digit = length % 128
        length //= 128
        if length > 0:
            digit |= 0x80
        out.append(digit)
        if length == 0:
            break
    return bytes(out)


def _encode_str(s: str) -> bytes:
    b = s.encode("utf-8")
    return struct.pack("!H", len(b)) + b


def build_receipt_only_payment_ack(
    trip_id: str,
    fare_kes: float,
    till_number: str,
    receipt: Optional[str] = None,
    method: str = "M-PESA_TILL",
) -> Dict[str, Any]:
    """Build a strictly receipt-only M-PESA Business Till confirmation payload.

    Security invariant (thesis_v03/review.tex):
    Confirms receipt for the exact trip without exposing Till balance,
    account float, credentials, or any withdrawal capability.
    """
    return {
        "trip_id": trip_id,
        "paid": True,
        "fare_kes": round(float(fare_kes), 1),
        "method": method,
        "till": till_number,
        "receipt": receipt or generate_mpesa_receipt(),
        "receipt_only": True,
    }


class MiniMqttClient:
    def __init__(self, host: str = "broker.emqx.io", port: int = 1883) -> None:
        self.host = host
        self.port = port
        self.sock: Optional[socket.socket] = None
        self.pkt_id = 1

    def connect(self, client_id: Optional[str] = None, timeout: float = 8.0) -> None:
        cid = client_id or f"uon-backend-{random.randint(10000, 99999)}"
        self.sock = socket.create_connection((self.host, self.port), timeout=timeout)
        var_hdr = _encode_str("MQTT") + bytes([0x04, 0x02]) + struct.pack("!H", 60)
        payload = _encode_str(cid)
        pkt = bytes([0x10]) + _encode_rem_len(len(var_hdr) + len(payload)) + var_hdr + payload
        self.sock.sendall(pkt)
        resp = self._read_exact(4)
        if len(resp) < 4 or resp[0] != 0x20 or resp[3] != 0x00:
            raise RuntimeError(f"MQTT CONNACK failed: {resp!r}")

    def _read_exact(self, n: int) -> bytes:
        assert self.sock is not None
        buf = bytearray()
        while len(buf) < n:
            chunk = self.sock.recv(n - len(buf))
            if not chunk:
                raise ConnectionError("MQTT socket closed while reading")
            buf.extend(chunk)
        return bytes(buf)

    def publish(self, topic: str, payload: str, retain: bool = False) -> None:
        assert self.sock is not None
        flags = 0x30 | (0x01 if retain else 0x00)
        body = _encode_str(topic) + payload.encode("utf-8")
        self.sock.sendall(bytes([flags]) + _encode_rem_len(len(body)) + body)

    def subscribe(self, topic: str) -> None:
        assert self.sock is not None
        pid = self.pkt_id
        self.pkt_id = (self.pkt_id % 65535) + 1
        body = struct.pack("!H", pid) + _encode_str(topic) + bytes([0x00])
        self.sock.sendall(bytes([0x82]) + _encode_rem_len(len(body)) + body)

    def ping(self) -> None:
        assert self.sock is not None
        self.sock.sendall(bytes([0xC0, 0x00]))

    def read_publish(self, timeout_s: float = 0.25) -> Optional[Tuple[str, str]]:
        assert self.sock is not None
        self.sock.settimeout(timeout_s)
        try:
            b0 = self.sock.recv(1)
        except socket.timeout:
            return None
        if not b0:
            raise ConnectionError("MQTT broker closed connection")
        ptype = b0[0] >> 4
        mult = 1
        rem_len = 0
        while True:
            b = self._read_exact(1)[0]
            rem_len += (b & 127) * mult
            if (b & 128) == 0:
                break
            mult *= 128
        body = self._read_exact(rem_len) if rem_len > 0 else b""
        if ptype == 3 and len(body) >= 2:
            tlen = struct.unpack("!H", body[:2])[0]
            topic = body[2 : 2 + tlen].decode("utf-8", errors="replace")
            qos = (b0[0] >> 1) & 0x03
            offset = 2 + tlen + (2 if qos > 0 else 0)
            msg = body[offset:].decode("utf-8", errors="replace")
            return topic, msg
        return None

    def close(self) -> None:
        if self.sock:
            try:
                self.sock.sendall(bytes([0xE0, 0x00]))
            except OSError:
                pass
            try:
                self.sock.close()
            except OSError:
                pass
            self.sock = None


class MqttBridge:
    def __init__(
        self,
        db: DispatchDB,
        host: str = "broker.emqx.io",
        port: int = 1883,
        mock_mode: bool = False,
        on_event: Optional[Callable[[str, Dict[str, Any]], None]] = None,
    ) -> None:
        self.db = db
        self.host = host
        self.port = port
        self.mock_mode = mock_mode
        self._on_event = on_event

        self._stop_evt = threading.Event()
        self._outbox: "queue.Queue[Tuple[str, str, bool]]" = queue.Queue()
        self._thread: Optional[threading.Thread] = None
        self._connected = False
        self._last_error = ""
        self._recent_published: List[Tuple[str, str, bool]] = []
        self._own_echo_lock = threading.Lock()
        self._own_echo_hashes: List[Tuple[float, str, str]] = []

    @property
    def connected(self) -> bool:
        return True if self.mock_mode else self._connected

    @property
    def last_error(self) -> str:
        return self._last_error

    @property
    def published_history(self) -> List[Tuple[str, str, bool]]:
        return list(self._recent_published)

    def start(self) -> None:
        if self.mock_mode:
            self._connected = True
            return
        if self._thread and self._thread.is_alive():
            return
        self._stop_evt.clear()
        self._thread = threading.Thread(target=self._run_loop, name="mqtt-bridge", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_evt.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2.0)
        self._connected = False

    def _emit(self, event_name: str, data: Dict[str, Any]) -> None:
        if self._on_event:
            try:
                self._on_event(event_name, data)
            except Exception:
                pass

    def _mark_own_publish(self, topic: str, payload: str) -> None:
        now = time.monotonic()
        with self._own_echo_lock:
            self._own_echo_hashes = [
                (ts, t, p) for (ts, t, p) in self._own_echo_hashes if now - ts < 6.0
            ]
            self._own_echo_hashes.append((now, topic, payload))

    def _is_own_echo(self, topic: str, payload: str) -> bool:
        now = time.monotonic()
        with self._own_echo_lock:
            for idx, (ts, t, p) in enumerate(self._own_echo_hashes):
                if now - ts < 6.0 and t == topic and p == payload:
                    self._own_echo_hashes.pop(idx)
                    return True
        return False

    def publish(self, topic: str, payload: Dict[str, Any] | str, retain: bool = False) -> Dict[str, Any]:
        payload_str = payload if isinstance(payload, str) else json.dumps(payload, separators=(",", ":"))
        self._mark_own_publish(topic, payload_str)
        self._recent_published.append((topic, payload_str, retain))
        if len(self._recent_published) > 200:
            self._recent_published = self._recent_published[-200:]

        ev = self.db.log_telemetry(topic, "OUT", payload_str)
        self._emit("telemetry", ev)

        if not self.mock_mode:
            self.db.enqueue_mqtt(topic, payload_str, retain)
        return ev

    def handle_incoming(self, topic: str, payload_str: str) -> None:
        """Process an inbound MQTT message from the ESP32-S3 (or another Nairobi terminal)."""
        if self._is_own_echo(topic, payload_str):
            return

        ev = self.db.log_telemetry(topic, "IN", payload_str)
        self._emit("telemetry", ev)

        # Empty retained hazard payload clears a hazard
        if topic.startswith(TOPIC_HAZARDS_PREFIX) and not payload_str.strip():
            hid = topic[len(TOPIC_HAZARDS_PREFIX):]
            if hid:
                self.db.deactivate_hazard(hid)
                self._emit("hazards", {"cleared": hid})
            return

        try:
            data = json.loads(payload_str)
        except json.JSONDecodeError:
            return
        if not isinstance(data, dict):
            return

        if topic == TOPIC_HISTORY:
            device = data.get("device_id", "")
            request_id = data.get("request_id", "")
            try:
                self.db.validate_history_device(device)
                self.db.validate_history_device(request_id)
                reply = f"uon/cab/nav/history/{device}/reply"
                if data.get("op") == "upload":
                    record = data.get("record")
                    saved = self.db.upsert_history(device, record)
                    self.publish(reply, {"op": "ack", "request_id": request_id, "ok": True,
                                         "id": saved["id"], "revision": record["revision"], "record": saved,
                                         "server_time": int(time.time())})
                    self._emit("history", {"device_id": device, "record": saved})
                elif data.get("op") == "fetch":
                    page = self.db.history_page(device, data.get("cursor", 0), 4)
                    for record in page["records"]:
                        self.publish(reply, {"op": "record", "request_id": request_id, "record": record})
                    self.publish(reply, {"op": "done", "request_id": request_id,
                                         "cursor": page["cursor"], "more": page["more"],
                                         "server_time": int(time.time())})
            except (ValueError, TypeError, KeyError) as exc:
                # No positive ACK for malformed, conflicting, or uncommitted data.
                self._emit("history_error", {"error": str(exc)})
            return

        if topic == TOPIC_STATUS:
            trip = self.db.record_trip_status_event(data)
            if trip:
                self._emit("trip", trip)
            else:
                self._emit("settings", self.db.get_settings())
            drv = self.db.get_driver(str(data.get("driver_id") or "CAB-01"))
            if drv:
                self._emit("driver", drv)
        elif topic == TOPIC_CANCEL:
            tid = str(data.get("trip_id") or "TR-UNKNOWN")
            by = str(data.get("by") or "DRIVER")
            reason = str(data.get("reason") or "Cancelled")
            trip = self.db.cancel_trip(tid, cancelled_by=by, reason=reason)
            self._emit("trip", trip)
        elif topic == TOPIC_DROPOFF:
            trip = self.db.record_dropoff_geofence(data)
            self._emit("trip", trip)
            settings = self.db.get_settings()
            if settings["auto_mpesa_ack"]:
                ack = build_receipt_only_payment_ack(
                    trip_id=trip["trip_id"],
                    fare_kes=trip["final_fare_kes"] or trip["est_fare_kes"],
                    till_number=settings["till_number"],
                )
                settled = self.db.confirm_trip_payment(
                    trip_id=trip["trip_id"],
                    fare_kes=ack["fare_kes"],
                    method=ack["method"],
                    receipt=ack["receipt"],
                )
                self.publish(TOPIC_PAYMENT, ack, retain=False)
                self._emit("trip", settled)
                self._emit("payment", ack)
        elif topic == TOPIC_SOS:
            alert = self.db.add_sos_alert(
                trip_id=str(data.get("trip_id") or "SOS"),
                lat=float(data.get("lat", 0.0)),
                lon=float(data.get("lon", 0.0)),
                speed_kmh=float(data.get("speed_kmh", 0.0)),
                road=str(data.get("road") or "Unknown Road"),
            )
            self._emit("sos", alert)
        elif topic == TOPIC_COMMS:
            msg = self.db.add_message(
                trip_id=str(data.get("trip_id") or "RIDE"),
                direction="DRIVER->PASSENGER",
                event_type=str(data.get("event") or "SMS_TEXT"),
                sender=f"Driver ({data.get('passenger', 'Passenger')})",
                phone=str(data.get("phone") or ""),
                body=str(data.get("text") or ""),
            )
            self._emit("message", msg)
        elif topic == TOPIC_PASSENGER_MSG:
            msg = self.db.add_message(
                trip_id=str(data.get("trip_id") or "ACTIVE"),
                direction="PASSENGER->DRIVER",
                event_type="SMS_TEXT",
                sender=str(data.get("from") or "Passenger"),
                body=str(data.get("msg") or ""),
            )
            self._emit("message", msg)
        elif topic.startswith(TOPIC_HAZARDS_PREFIX):
            hid = topic[len(TOPIC_HAZARDS_PREFIX):] or f"hz-{int(time.time())}"
            lat = float(data.get("lat", 0.0))
            lon = float(data.get("lon", 0.0))
            if lat != 0.0 or lon != 0.0:
                hz = self.db.upsert_hazard(
                    hazard_id=hid,
                    lat=lat,
                    lon=lon,
                    road=str(data.get("road") or "Nairobi Road"),
                    hazard_type=str(data.get("type") or "ROADBLOCK"),
                    source="MQTT",
                )
                self._emit("hazards", hz)

    def _run_loop(self) -> None:
        backoff = 1.0
        while not self._stop_evt.is_set():
            client = MiniMqttClient(self.host, self.port)
            try:
                client.connect()
                client.subscribe("uon/cab/nav/#")
                self._connected = True
                self._last_error = ""
                backoff = 1.0
                self._emit("mqtt_status", {"connected": True, "host": self.host, "port": self.port})
                last_ping = time.monotonic()

                while not self._stop_evt.is_set():
                    # Durable SQLite queue also supports WSGI + an external gateway.
                    for row in self.db.pending_mqtt():
                        self._mark_own_publish(row['topic'], row['payload'])
                        client.publish(row['topic'], row['payload'], retain=bool(row['retain']))
                        self.db.ack_mqtt([row['id']])

                    item = client.read_publish(timeout_s=0.2)
                    if item:
                        self.handle_incoming(item[0], item[1])

                    if time.monotonic() - last_ping >= 25.0:
                        client.ping()
                        last_ping = time.monotonic()
            except Exception as exc:
                self._connected = False
                self._last_error = str(exc)
                self._emit("mqtt_status", {"connected": False, "error": self._last_error})
            finally:
                client.close()

            if not self._stop_evt.is_set():
                self._stop_evt.wait(backoff)
                backoff = min(backoff * 2.0, 15.0)
