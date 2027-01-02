"""Flask Dispatch, M-PESA Business Till Settlement & Telemetry Backend
for the Nairobi Offline-First ESP32-S3 Cab Navigation System.

Run locally:
    python3 backend/app.py
"""

from __future__ import annotations

import atexit
import csv
import io
import json
import os
import queue
import sys
import threading
import time
from uuid import uuid4
from pathlib import Path
from typing import Any, Dict, Optional, Set

from flask import Flask, Response, jsonify, request, send_from_directory
from flask_cors import CORS

BACKEND_DIR = Path(__file__).resolve().parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from database import (  # noqa: E402
    DEFAULT_DB_PATH,
    NAIROBI_LANDMARKS,
    NAIROBI_PRESETS,
    DispatchDB,
    estimate_nairobi_trip,
)
from mqtt_bridge import (  # noqa: E402
    TOPIC_CANCEL,
    TOPIC_DISPATCH,
    TOPIC_HAZARDS_PREFIX,
    TOPIC_PASSENGER_MSG,
    TOPIC_PAYMENT,
    MqttBridge,
    build_receipt_only_payment_ack,
)


class EventBus:
    """Thread-safe SSE fan-out bus from the MQTT worker thread to connected browsers."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._clients: Set["queue.Queue[str]"] = set()

    def subscribe(self) -> "queue.Queue[str]":
        q: "queue.Queue[str]" = queue.Queue(maxsize=100)
        with self._lock:
            self._clients.add(q)
        return q

    def unsubscribe(self, q: "queue.Queue[str]") -> None:
        with self._lock:
            self._clients.discard(q)

    def publish(self, event_name: str, data: Dict[str, Any]) -> None:
        frame = f"event: {event_name}\ndata: {json.dumps(data)}\n\n"
        with self._lock:
            targets = list(self._clients)
        for q in targets:
            if q.full():
                try:
                    q.get_nowait()
                except queue.Empty:
                    pass
            try:
                q.put_nowait(frame)
            except queue.Full:
                pass


def create_app(
    db_path: str | Path = DEFAULT_DB_PATH,
    mqtt_host: Optional[str] = None,
    mqtt_port: Optional[int] = None,
    mock_mqtt: bool = False,
    start_mqtt: bool = True,
) -> Flask:
    broker_host = mqtt_host or os.environ.get("MQTT_HOST", "broker.emqx.io")
    broker_port = mqtt_port or int(os.environ.get("MQTT_PORT", "1883"))

    db = DispatchDB(db_path)
    bus = EventBus()
    mqtt = MqttBridge(
        db=db,
        host=broker_host,
        port=broker_port,
        mock_mode=mock_mqtt,
        on_event=bus.publish,
    )
    if start_mqtt:
        mqtt.start()

    static_dir = BACKEND_DIR / "static"
    app = Flask(__name__, static_folder=str(static_dir), static_url_path="/static")
    CORS(app)

    # Attach services to app for clean lifecycle management and tests
    app.config["DISPATCH_DB"] = db
    app.config["MQTT_BRIDGE"] = mqtt
    app.config["EVENT_BUS"] = bus

    @app.route("/")
    @app.route("/passenger")
    @app.route("/driver")
    @app.route("/ops")
    def index():
        index_html = static_dir / "index.html"
        if not index_html.exists():
            return jsonify({"service": "Nairobi Cab Dispatch Backend", "status": "ok"})
        return send_from_directory(str(static_dir), "index.html")

    @app.route("/api/health", methods=["GET"])
    def health():
        return jsonify({
            "status": "ok",
            "mqtt_connected": mqtt.connected or db.gateway_connected(),
            "polling": os.environ.get("CAB_GATEWAY_MODE", "0") == "1",
            "mqtt_host": mqtt.host,
            "mqtt_port": mqtt.port,
            "mqtt_error": mqtt.last_error,
            "mock_mqtt": mqtt.mock_mode,
        })

    @app.route("/api/dashboard", methods=["GET"])
    def dashboard():
        near_lat = request.args.get("lat", type=float)
        near_lon = request.args.get("lon", type=float)
        return jsonify({
            "mqtt": {
                "connected": mqtt.connected or db.gateway_connected(),
                "host": mqtt.host,
                "port": mqtt.port,
                "error": mqtt.last_error,
            },
            "stats": db.summary_stats(),
            "settings": db.get_settings(),
            "presets": NAIROBI_PRESETS,
            "landmarks": NAIROBI_LANDMARKS,
            "users": db.list_users(),
            "drivers": db.list_drivers(near_lat=near_lat, near_lon=near_lon),
            "trips": db.list_trips(limit=30),
            "passenger_trips": db.list_passenger_trips(request.args.get("user_id", "")),
            "messages": db.list_messages(limit=50),
            "hazards": db.list_hazards(active_only=True),
            "sos_alerts": db.list_sos_alerts(limit=20),
            "telemetry": db.list_telemetry(limit=60),
        })

    # --- Users (Passengers) ---
    @app.route("/api/users", methods=["GET"])
    def list_users():
        return jsonify(db.list_users())

    @app.route("/api/users", methods=["POST"])
    def create_user():
        body = request.get_json(silent=True) or {}
        name = str(body.get("name") or "").strip()
        phone = str(body.get("phone") or "").strip()
        if not name or not phone:
            return jsonify({"error": "name and phone are required"}), 400
        usr = db.upsert_user(
            name=name,
            phone=phone,
            user_id=body.get("user_id"),
            home_label=str(body.get("home_label") or "University of Nairobi (Main)"),
            home_lat=float(body.get("home_lat", -1.27970)),
            home_lon=float(body.get("home_lon", 36.81610)),
        )
        bus.publish("user", usr)
        return jsonify({"ok": True, "user": usr})

    # --- Drivers & Nearby Cabs ---
    @app.route("/api/drivers", methods=["GET"])
    def list_drivers():
        near_lat = request.args.get("lat", type=float)
        near_lon = request.args.get("lon", type=float)
        return jsonify(db.list_drivers(near_lat=near_lat, near_lon=near_lon))

    @app.route("/api/drivers", methods=["POST"])
    def create_driver():
        body = request.get_json(silent=True) or {}
        name = str(body.get("name") or "").strip()
        phone = str(body.get("phone") or "").strip()
        vehicle_model = str(body.get("vehicle_model") or "Toyota Axio • White").strip()
        plate = str(body.get("plate") or "KDP 101A").strip().upper()
        if not name or not phone:
            return jsonify({"error": "name and phone are required"}), 400
        drv = db.upsert_driver(
            name=name,
            phone=phone,
            vehicle_model=vehicle_model,
            plate=plate,
            driver_id=body.get("driver_id"),
            lat=float(body.get("lat", -1.28150)),
            lon=float(body.get("lon", 36.81720)),
            road=str(body.get("road") or "Nairobi CBD"),
            online=bool(body.get("online", True)),
            is_hardware_terminal=bool(body.get("is_hardware_terminal", False)),
        )
        bus.publish("driver", drv)
        return jsonify({"ok": True, "driver": drv})

    @app.route("/api/drivers/<driver_id>", methods=["PATCH"])
    def update_driver(driver_id: str):
        body = request.get_json(silent=True) or {}
        if body.get("online") is not None:
            db.record_driver_presence(driver_id, bool(body["online"]))
        elif body.get("lat") is not None and body.get("lon") is not None:
            db.record_driver_presence(driver_id)
        updated = db.update_driver_state(
            driver_id=driver_id,
            online=None if body.get("online") is None else bool(body["online"]),
            busy=None if body.get("busy") is None else bool(body["busy"]),
            lat=None if body.get("lat") is None else float(body["lat"]),
            lon=None if body.get("lon") is None else float(body["lon"]),
            road=body.get("road"),
            net_mode=body.get("net_mode"),
            active_trip_id=body.get("active_trip_id"),
        )
        if not updated:
            return jsonify({"error": f"Driver '{driver_id}' not found"}), 404
        bus.publish("driver", updated)
        return jsonify({"ok": True, "driver": updated})

    @app.route("/api/drivers/<driver_id>/trips/<trip_id>/action", methods=["POST"])
    def driver_trip_action(driver_id: str, trip_id: str):
        drv = db.get_driver(driver_id)
        if not drv:
            return jsonify({"error": f"Driver '{driver_id}' not found"}), 404
        trip = db.get_trip(trip_id)
        if not trip:
            return jsonify({"error": f"Trip '{trip_id}' not found"}), 404
        body = request.get_json(silent=True) or {}
        action = str(body.get("action") or "").upper()
        event_map = {
            "ACCEPT": "S1_START",
            "ARRIVED": "ARRIVED_PICKUP",
            "START": "TRIP_STARTED",
            "COMPLETE": "TRIP_CONFIRMED",
        }
        if action == "CANCEL":
            reason = str(body.get("reason") or "Driver cancelled ride").strip()
            cancelled = db.cancel_trip(trip_id, cancelled_by="DRIVER", reason=reason)
            mqtt.publish(TOPIC_CANCEL, {"trip_id": trip_id, "by": "DRIVER", "reason": reason}, retain=False)
            bus.publish("trip", cancelled)
            bus.publish("driver", db.get_driver(driver_id) or drv)
            return jsonify({"ok": True, "trip": cancelled, "driver": db.get_driver(driver_id)})
        if action not in event_map:
            return jsonify({"error": "action must be ACCEPT, ARRIVED, START, COMPLETE, or CANCEL"}), 400
        ev_payload: Dict[str, Any] = {
            "trip_id": trip_id,
            "driver_id": driver_id,
            "event": event_map[action],
            "dist_m": float(body.get("dist_m", (trip["est_dist_km"] or 3.5) * 1000.0)),
            "fare_kes": float(body.get("fare_kes", trip["final_fare_kes"] or trip["est_fare_kes"] or 280.0)),
            "rating": int(body.get("rating", 5)),
        }
        updated_trip = db.record_trip_status_event(ev_payload)
        updated_drv = db.get_driver(driver_id)
        if updated_trip:
            bus.publish("trip", updated_trip)
        if updated_drv:
            bus.publish("driver", updated_drv)
        return jsonify({"ok": True, "trip": updated_trip, "driver": updated_drv})

    @app.route("/api/trips/estimate", methods=["POST"])
    def estimate_trip_route():
        body = request.get_json(silent=True) or {}
        if any(body.get(k) is None for k in ("origin_lat", "origin_lon", "dest_lat", "dest_lon")):
            return jsonify({"error": "origin_lat, origin_lon, dest_lat, dest_lon required"}), 400
        olat, olon = float(body["origin_lat"]), float(body["origin_lon"])
        dlat, dlon = float(body["dest_lat"]), float(body["dest_lon"])
        dist_km, est_min, fare_kes = estimate_nairobi_trip(olat, olon, dlat, dlon)
        return jsonify({
            "est_dist_km": dist_km,
            "est_min": est_min,
            "est_fare_kes": fare_kes,
            "nearby_cabs": [d for d in db.list_drivers(near_lat=olat, near_lon=olon) if d["available"]],
        })

    @app.route("/api/trips", methods=["GET"])
    def list_trips():
        return jsonify(db.list_trips(limit=50))

    @app.route("/api/trips/dispatch", methods=["POST"])
    @app.route("/api/trips/request", methods=["POST"])
    def dispatch_trip():
        body = request.get_json(silent=True) or {}
        preset = body.get("preset")
        user_id = str(body.get("user_id") or "").strip()
        user_rec = db.get_user(user_id) if user_id else None
        passenger = str(body.get("passenger") or (user_rec["name"] if user_rec else "Mercy Wambui")).strip() or "Nairobi Rider"
        phone = str(body.get("phone") or (user_rec["phone"] if user_rec else "+254 711 408 920")).strip()

        if preset and preset in NAIROBI_PRESETS:
            p = NAIROBI_PRESETS[preset]
            olat, olon = float(p["origin"][0]), float(p["origin"][1])
            dlat, dlon = float(p["dest"][0]), float(p["dest"][1])
            label = str(body.get("label") or p["label"])
            est_dist_km = float(body["est_dist_km"]) if body.get("est_dist_km") is not None else float(p["est_dist_km"])
            est_fare_kes = float(body["est_fare_kes"]) if body.get("est_fare_kes") is not None else float(p["est_fare_kes"])
            trip_id = str(body.get("trip_id") or f"{p['trip_id']}-{uuid4().hex[:12]}")
        else:
            if any(body.get(k) is None for k in ("origin_lat", "origin_lon", "dest_lat", "dest_lon")):
                return jsonify({"error": "Provide either preset (trip1..trip5) or origin/dest lat & lon."}), 400
            olat, olon = float(body["origin_lat"]), float(body["origin_lon"])
            dlat, dlon = float(body["dest_lat"]), float(body["dest_lon"])
            calc_km, _calc_min, calc_fare = estimate_nairobi_trip(olat, olon, dlat, dlon)
            pickup_lbl = str(body.get("pickup_label") or "").strip()
            drop_lbl = str(body.get("dropoff_label") or "").strip()
            default_lbl = f"{pickup_lbl} -> {drop_lbl}" if (pickup_lbl and drop_lbl) else "Custom Nairobi Trip"
            label = str(body.get("label") or default_lbl)
            est_dist_km = float(body["est_dist_km"]) if body.get("est_dist_km") is not None else calc_km
            est_fare_kes = float(body["est_fare_kes"]) if body.get("est_fare_kes") is not None else calc_fare
            trip_id = str(body.get("trip_id") or f"TR-REQ-{uuid4().hex[:12]}")

        ride_mode = body.get("ride_mode")
        if ride_mode is not None and (not isinstance(ride_mode, str) or ride_mode not in {"REAL", "SIM"}):
            return jsonify({"error": "Choose Real or Simulated ride mode."}), 400
        preferred_drv = str(body.get("driver_id") or "").strip() or None
        assigned_driver = db.pick_available_driver(olat, olon, preferred_driver_id=preferred_drv, ride_mode=ride_mode)
        if assigned_driver is None:
            return jsonify({"error": f"No online, available driver{' in ' + ride_mode + ' mode with a current location' if ride_mode else ''}. Please try again shortly."}), 409
        driver_id = assigned_driver["driver_id"]

        trip = db.upsert_trip(
            trip_id=trip_id,
            label=label,
            passenger=passenger,
            phone=phone,
            origin_lat=olat,
            origin_lon=olon,
            dest_lat=dlat,
            dest_lon=dlon,
            est_dist_km=est_dist_km,
            est_fare_kes=est_fare_kes,
            status="DISPATCHED",
            driver_id=driver_id,
            user_id=user_id,
            ride_mode=ride_mode or assigned_driver["drive_mode"],
        )
        mqtt_payload = {
            "ride_mode": trip["ride_mode"],
            "trip_id": trip_id,
            "driver_id": driver_id,
            "label": label,
            "passenger": passenger,
            "phone": phone,
            "origin": [round(olat, 6), round(olon, 6)],
            "dest": [round(dlat, 6), round(dlon, 6)],
            "est_dist_km": round(est_dist_km, 2),
            "est_fare_kes": round(est_fare_kes, 1),
            "pin": trip["pickup_pin"],
        }
        mqtt.publish(TOPIC_DISPATCH, mqtt_payload, retain=False)
        bus.publish("trip", trip)
        if assigned_driver:
            bus.publish("driver", assigned_driver)
        return jsonify({
            "ok": True,
            "trip": trip,
            "driver": assigned_driver,
            "mqtt_topic": TOPIC_DISPATCH,
            "mqtt_payload": mqtt_payload,
        })

    @app.route("/api/trips/<trip_id>/cancel", methods=["POST"])
    def cancel_trip(trip_id: str):
        trip = db.get_trip(trip_id)
        if not trip:
            return jsonify({"error": f"Trip '{trip_id}' not found"}), 404
        body = request.get_json(silent=True) or {}
        by = str(body.get("by") or "PASSENGER").upper()
        reason = str(body.get("reason") or "Passenger cancelled trip").strip()
        cancelled = db.cancel_trip(trip_id, cancelled_by=by, reason=reason)
        payload = {"trip_id": trip_id, "by": by, "reason": reason}
        mqtt.publish(TOPIC_CANCEL, payload, retain=False)
        bus.publish("trip", cancelled)
        return jsonify({"ok": True, "trip": cancelled, "mqtt_topic": TOPIC_CANCEL, "mqtt_payload": payload})

    @app.route("/api/trips/<trip_id>/confirm-payment", methods=["POST"])
    def confirm_payment(trip_id: str):
        trip = db.get_trip(trip_id)
        if not trip:
            return jsonify({"error": f"Trip '{trip_id}' not found"}), 404
        body = request.get_json(silent=True) or {}
        settings = db.get_settings()
        fare = (
            float(body["fare_kes"])
            if body.get("fare_kes") is not None
            else (trip["final_fare_kes"] if trip["final_fare_kes"] > 0 else trip["est_fare_kes"])
        )
        method = str(body.get("method") or "M-PESA_TILL")
        receipt = body.get("receipt")
        ack = build_receipt_only_payment_ack(
            trip_id=trip_id,
            fare_kes=fare,
            till_number=settings["till_number"],
            receipt=receipt,
            method=method,
        )
        settled = db.confirm_trip_payment(
            trip_id=trip_id,
            fare_kes=ack["fare_kes"],
            method=ack["method"],
            receipt=ack["receipt"],
        )
        mqtt.publish(TOPIC_PAYMENT, ack, retain=False)
        bus.publish("trip", settled)
        bus.publish("payment", ack)
        return jsonify({"ok": True, "trip": settled, "payment_ack": ack})

    @app.route("/api/messages", methods=["GET"])
    def list_messages():
        return jsonify(db.list_messages(limit=80))

    @app.route("/api/messages/send", methods=["POST"])
    def send_passenger_message():
        body = request.get_json(silent=True) or {}
        sender = str(body.get("sender") or "Grace Mwangi").strip() or "Passenger"
        msg = str(body.get("msg") or "").strip()
        trip_id = str(body.get("trip_id") or "ACTIVE").strip()
        if not msg:
            return jsonify({"error": "Message body 'msg' is required"}), 400
        payload = {"from": sender, "msg": msg, "trip_id": trip_id}
        mqtt.publish(TOPIC_PASSENGER_MSG, payload, retain=False)
        saved = db.add_message(
            trip_id=trip_id,
            direction="PASSENGER->DRIVER",
            event_type="SMS_TEXT",
            sender=sender,
            body=msg,
        )
        bus.publish("message", saved)
        return jsonify({"ok": True, "message": saved, "mqtt_topic": TOPIC_PASSENGER_MSG})

    @app.route("/api/hazards", methods=["GET"])
    def list_hazards():
        return jsonify(db.list_hazards(active_only=True))

    @app.route("/api/hazards", methods=["POST"])
    def create_hazard():
        body = request.get_json(silent=True) or {}
        if body.get("lat") is None or body.get("lon") is None or not str(body.get("road") or "").strip():
            return jsonify({"error": "lat, lon, and road are required"}), 400
        lat = float(body["lat"])
        lon = float(body["lon"])
        road = str(body["road"]).strip()
        htype = str(body.get("hazard_type") or "ROADBLOCK").strip().upper()
        hid = str(body.get("hazard_id") or f"nbo{int(time.time()) % 10000}").strip()
        hz = db.upsert_hazard(
            hazard_id=hid,
            lat=lat,
            lon=lon,
            road=road,
            hazard_type=htype,
            source="DISPATCH",
        )
        payload = {"lat": round(lat, 6), "lon": round(lon, 6), "road": road, "type": htype}
        mqtt.publish(f"{TOPIC_HAZARDS_PREFIX}{hid}", payload, retain=True)
        bus.publish("hazards", hz)
        return jsonify({"ok": True, "hazard": hz, "mqtt_topic": f"{TOPIC_HAZARDS_PREFIX}{hid}"})

    @app.route("/api/hazards/<hazard_id>", methods=["DELETE"])
    def clear_hazard(hazard_id: str):
        db.deactivate_hazard(hazard_id)
        mqtt.publish(f"{TOPIC_HAZARDS_PREFIX}{hazard_id}", "", retain=True)
        bus.publish("hazards", {"cleared": hazard_id})
        return jsonify({"ok": True, "cleared": hazard_id})

    @app.route("/api/gateway/incoming", methods=["POST"])
    def gateway_incoming():
        body = request.get_json(silent=True) or {}
        topic, payload = body.get("topic"), body.get("payload")
        if (not isinstance(topic, str) or not topic.startswith("uon/cab/nav/") or len(topic) > 160
                or not isinstance(payload, str) or len(payload) > 16384):
            return jsonify({"error": "Invalid MQTT envelope"}), 400
        mqtt.handle_incoming(topic, payload)
        return jsonify({"ok": True})

    @app.route("/api/gateway/outbox", methods=["GET"])
    def gateway_outbox():
        return jsonify({"messages": db.pending_mqtt()})

    @app.route("/api/gateway/ack", methods=["POST"])
    def gateway_ack():
        try:
            db.ack_mqtt((request.get_json(silent=True) or {}).get("ids", []))
        except (ValueError, TypeError):
            return jsonify({"error": "Invalid outbox ACK"}), 400
        return jsonify({"ok": True})

    @app.route("/api/gateway/heartbeat", methods=["POST"])
    def gateway_heartbeat():
        connected = (request.get_json(silent=True) or {}).get("connected", False)
        if type(connected) is not bool:
            return jsonify({"error": "Invalid gateway state"}), 400
        db.gateway_heartbeat(connected)
        return jsonify({"ok": True})

    @app.route("/api/devices/<device_id>/history", methods=["GET"])
    def device_history(device_id):
        try:
            return jsonify(db.history_page(device_id, int(request.args.get("after", 0)),
                                           int(request.args.get("limit", 40))))
        except (ValueError, TypeError) as exc:
            return jsonify({"error": str(exc)}), 400

    @app.route("/api/sos", methods=["GET"])
    def list_sos():
        return jsonify(db.list_sos_alerts(limit=30))

    @app.route("/api/sos/<int:sos_id>/resolve", methods=["POST"])
    def resolve_sos(sos_id: int):
        resolved = db.resolve_sos_alert(sos_id)
        if not resolved:
            return jsonify({"error": f"SOS alert #{sos_id} not found"}), 404
        bus.publish("sos", resolved)
        return jsonify({"ok": True, "sos": resolved})

    @app.route("/api/settings", methods=["PATCH"])
    def update_settings():
        body = request.get_json(silent=True) or {}
        auto_ack = body.get("auto_mpesa_ack")
        if auto_ack is not None:
            auto_ack = bool(auto_ack)
        drv_online = body.get("driver_online")
        if drv_online is not None:
            drv_online = bool(drv_online)
        updated = db.update_settings(
            auto_mpesa_ack=auto_ack,
            driver_online=drv_online,
            till_number=body.get("till_number"),
            business_name=body.get("business_name"),
        )
        bus.publish("settings", updated)
        return jsonify(updated)

    @app.route("/api/telemetry/export.csv", methods=["GET"])
    def export_telemetry_csv():
        rows = db.list_telemetry(limit=5000)
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(["id", "created_at", "direction", "topic", "payload_bytes", "payload_json"])
        for r in reversed(rows):
            writer.writerow([r["id"], r["created_at"], r["direction"], r["topic"], r["payload_bytes"], r["payload_json"]])
        return Response(
            buf.getvalue(),
            mimetype="text/csv",
            headers={"Content-Disposition": "attachment; filename=nairobi_cab_telemetry.csv"},
        )

    @app.route("/api/stream", methods=["GET"])
    def sse_stream():
        if os.environ.get("CAB_GATEWAY_MODE", "0") == "1":
            return jsonify({"polling": True}), 409
        q = bus.subscribe()

        def gen():
            try:
                yield f"event: hello\ndata: {json.dumps({'connected': mqtt.connected})}\n\n"
                while True:
                    try:
                        frame = q.get(timeout=15.0)
                        yield frame
                    except queue.Empty:
                        yield ": keepalive\n\n"
            finally:
                bus.unsubscribe(q)

        return Response(gen(), mimetype="text/event-stream", headers={"Cache-Control": "no-cache"})

    return app


def main() -> None:
    port = int(os.environ.get("PORT", "8000"))
    host = os.environ.get("HOST", "0.0.0.0")
    application = create_app()
    atexit.register(lambda: (application.config["MQTT_BRIDGE"].stop(), application.config["DISPATCH_DB"].close()))
    print(f"=== Nairobi Offline-First Cab Dispatch Backend ===")
    print(f"Web Console:  http://localhost:{port}")
    print(f"MQTT Broker:  {application.config['MQTT_BRIDGE'].host}:{application.config['MQTT_BRIDGE'].port} (uon/cab/nav/#)")
    print(f"Database:     {application.config['DISPATCH_DB'].db_path}")
    application.run(host=host, port=port, threaded=True, use_reloader=False)


if __name__ == "__main__":
    main()
