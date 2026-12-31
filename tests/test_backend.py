"""Automated unit & integration tests for the Nairobi Offline-First Cab Dispatch Backend."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app import create_app  # noqa: E402
from mqtt_bridge import (  # noqa: E402
    TOPIC_CANCEL,
    TOPIC_COMMS,
    TOPIC_DISPATCH,
    TOPIC_DROPOFF,
    TOPIC_HAZARDS_PREFIX,
    TOPIC_PASSENGER_MSG,
    TOPIC_PAYMENT,
    TOPIC_SOS,
    TOPIC_STATUS,
)


class BackendTestSuite(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "test_dispatch.db"
        self.app = create_app(db_path=self.db_path, mock_mqtt=True)
        self.app.testing = True
        self.client = self.app.test_client()
        self.db = self.app.config["DISPATCH_DB"]
        self.mqtt = self.app.config["MQTT_BRIDGE"]
        self.db.record_driver_presence("CAB-01")

    def tearDown(self) -> None:
        self.mqtt.stop()
        self.db.close()
        self._tmp.cleanup()

    def test_health_and_dashboard(self) -> None:
        r = self.client.get("/api/health")
        self.assertEqual(r.status_code, 200)
        self.assertTrue(r.get_json()["mqtt_connected"])

        d = self.client.get("/api/dashboard").get_json()
        self.assertTrue(d["settings"]["receipt_only_mode"])
        self.assertEqual(d["stats"]["trips_total"], 0)

        idx = self.client.get("/")
        self.assertEqual(idx.status_code, 200)
        self.assertIn("NAIROBI CAB OPS", idx.get_data(as_text=True))

    def test_dispatch_and_auto_mpesa_receipt_only_settlement(self) -> None:
        resp = self.client.post(
            "/api/trips/dispatch",
            json={"preset": "trip2", "trip_id": "TR-TEST-001", "passenger": "Amina Wanjiku", "est_fare_kes": 325.0},
        )
        self.assertEqual(resp.status_code, 200)
        body = resp.get_json()
        self.assertEqual(body["mqtt_topic"], TOPIC_DISPATCH)
        self.assertEqual(body["trip"]["status"], "DISPATCHED")

        # Simulate ESP32-S3 S1_START status packet -> EN_ROUTE_PICKUP
        self.mqtt.handle_incoming(
            TOPIC_STATUS,
            json.dumps({"trip_id": "TR-TEST-001", "event": "S1_START", "dist_m": 4780, "tiles": 77}),
        )
        t = self.db.get_trip("TR-TEST-001")
        self.assertEqual(t["status"], "EN_ROUTE_PICKUP")
        self.assertEqual(len(t["pickup_pin"]), 4)

        # Simulate ARRIVED_PICKUP -> TRIP_STARTED -> IN_TRANSIT
        self.mqtt.handle_incoming(TOPIC_STATUS, json.dumps({"trip_id": "TR-TEST-001", "event": "ARRIVED_PICKUP"}))
        self.assertEqual(self.db.get_trip("TR-TEST-001")["status"], "AT_PICKUP")
        self.mqtt.handle_incoming(TOPIC_STATUS, json.dumps({"trip_id": "TR-TEST-001", "event": "TRIP_STARTED"}))
        self.assertEqual(self.db.get_trip("TR-TEST-001")["status"], "IN_TRANSIT")

        # Simulate ESP32-S3 entering 400m destination geofence (S3 drop-off)
        self.mqtt.handle_incoming(
            TOPIC_DROPOFF,
            json.dumps({
                "trip_id": "TR-TEST-001",
                "event": "DEST_GEOFENCE_400M",
                "lat": -1.2921,
                "lon": 36.7876,
                "dist_m": 4810.0,
                "fare_kes": 330.0,
                "road": "Argwings Kodhek Road",
            }),
        )

        # Verify receipt-only payment ACK published to uon/cab/nav/payment WITHOUT Till balance/withdrawal fields
        pay_msgs = [p for (topic, p, _ret) in self.mqtt.published_history if topic == TOPIC_PAYMENT]
        self.assertEqual(len(pay_msgs), 1)
        ack = json.loads(pay_msgs[0])
        self.assertEqual(ack["trip_id"], "TR-TEST-001")
        self.assertTrue(ack["paid"])
        self.assertTrue(ack["receipt_only"])
        self.assertTrue(ack["receipt"].startswith("TL"))
        for forbidden in ("balance", "till_balance", "pin", "withdraw", "withdrawal_token"):
            self.assertNotIn(forbidden, ack)

        settled = self.db.get_trip("TR-TEST-001")
        self.assertEqual(settled["status"], "PAID")
        self.assertEqual(settled["payment_confirmed"], 1)

    def test_manual_till_confirmation_when_auto_ack_disabled(self) -> None:
        s = self.client.patch("/api/settings", json={"auto_mpesa_ack": False, "till_number": "991122"})
        self.assertEqual(s.status_code, 200)
        self.assertFalse(s.get_json()["auto_mpesa_ack"])

        self.mqtt.handle_incoming(
            TOPIC_DROPOFF,
            json.dumps({"trip_id": "TR-MANUAL-1", "dist_m": 3900.0, "fare_kes": 290.0, "road": "Waiyaki Way"}),
        )
        t = self.db.get_trip("TR-MANUAL-1")
        self.assertEqual(t["status"], "S3_GEOFENCE")
        self.assertEqual(t["payment_confirmed"], 0)

        conf = self.client.post("/api/trips/TR-MANUAL-1/confirm-payment", json={"fare_kes": 290.0})
        self.assertEqual(conf.status_code, 200)
        ack = conf.get_json()["payment_ack"]
        self.assertEqual(ack["till"], "991122")
        self.assertTrue(ack["paid"])
        self.assertTrue(ack["receipt_only"])

    def test_two_way_messaging(self) -> None:
        self.mqtt.handle_incoming(
            TOPIC_COMMS,
            json.dumps({
                "trip_id": "TR-NBO-002",
                "event": "SMS_TEXT",
                "passenger": "Grace Mwangi",
                "phone": "+254 701 554 220",
                "text": "AT GATE 2!",
            }),
        )
        r = self.client.post(
            "/api/messages/send",
            json={"sender": "Grace Mwangi", "msg": "Coming out now!", "trip_id": "TR-NBO-002"},
        )
        self.assertEqual(r.status_code, 200)
        msgs = self.client.get("/api/messages").get_json()
        self.assertEqual(len(msgs), 2)
        self.assertEqual(msgs[0]["direction"], "PASSENGER->DRIVER")
        self.assertEqual(msgs[1]["direction"], "DRIVER->PASSENGER")
        self.assertTrue(any(t == TOPIC_PASSENGER_MSG for (t, _, _) in self.mqtt.published_history))

    def test_hazards_sos_and_csv_export(self) -> None:
        h = self.client.post(
            "/api/hazards",
            json={"hazard_id": "nbo9", "lat": -1.2735, "lon": 36.8085, "road": "Chiromo Road", "hazard_type": "ROADBLOCK"},
        )
        self.assertEqual(h.status_code, 200)
        self.assertTrue(any(t == f"{TOPIC_HAZARDS_PREFIX}nbo9" and ret for (t, _, ret) in self.mqtt.published_history))

        clr = self.client.delete("/api/hazards/nbo9")
        self.assertEqual(clr.status_code, 200)
        self.assertEqual(len(self.client.get("/api/hazards").get_json()), 0)
        self.assertTrue(
            any(t == f"{TOPIC_HAZARDS_PREFIX}nbo9" and p == "" and ret for (t, p, ret) in self.mqtt.published_history)
        )

        self.mqtt.handle_incoming(
            TOPIC_SOS,
            json.dumps({
                "trip_id": "TR-NBO-002",
                "event": "SOS_EMERGENCY",
                "lat": -1.2889,
                "lon": 36.8235,
                "speed_kmh": 44.5,
                "road": "Harambee Avenue",
            }),
        )
        sos_list = self.client.get("/api/sos").get_json()
        self.assertEqual(len(sos_list), 1)
        self.assertEqual(sos_list[0]["status"], "ACTIVE")

        res = self.client.post(f"/api/sos/{sos_list[0]['id']}/resolve")
        self.assertEqual(res.status_code, 200)
        self.assertEqual(res.get_json()["sos"]["status"], "RESOLVED")

        csv_resp = self.client.get("/api/telemetry/export.csv")
        self.assertEqual(csv_resp.status_code, 200)
        csv_text = csv_resp.get_data(as_text=True)
        self.assertIn("payload_bytes", csv_text)
        self.assertIn("uon/cab/nav/sos", csv_text)

    def test_online_toggle_expiry_cancellation_and_rating(self) -> None:
        # Driver toggles OFFLINE then ONLINE via MQTT status
        self.mqtt.handle_incoming(TOPIC_STATUS, json.dumps({"trip_id": "CAB", "event": "DRIVER_OFFLINE"}))
        self.assertFalse(self.db.get_settings()["driver_online"])
        self.mqtt.handle_incoming(TOPIC_STATUS, json.dumps({"trip_id": "CAB", "event": "DRIVER_ONLINE"}))
        self.assertTrue(self.db.get_settings()["driver_online"])

        # Dispatch & expire after 20s timeout
        self.client.post("/api/trips/dispatch", json={"preset": "trip1", "trip_id": "TR-EXP-1"})
        self.mqtt.handle_incoming(TOPIC_STATUS, json.dumps({"trip_id": "TR-EXP-1", "event": "REQUEST_EXPIRED"}))
        self.assertEqual(self.db.get_trip("TR-EXP-1")["status"], "EXPIRED")

        # Dispatch & cancel by passenger via REST API -> publishes to uon/cab/nav/cancel
        self.client.post("/api/trips/dispatch", json={"preset": "trip3", "trip_id": "TR-CXL-1"})
        c = self.client.post("/api/trips/TR-CXL-1/cancel", json={"by": "PASSENGER", "reason": "Changed plans"})
        self.assertEqual(c.status_code, 200)
        self.assertEqual(c.get_json()["trip"]["status"], "CANCELLED")
        self.assertTrue(any(t == TOPIC_CANCEL for (t, _, _) in self.mqtt.published_history))

        # Final trip confirmation with 4-star rider rating
        self.client.post("/api/trips/dispatch", json={"preset": "trip4", "trip_id": "TR-RATE-1"})
        self.mqtt.handle_incoming(
            TOPIC_STATUS,
            json.dumps({"trip_id": "TR-RATE-1", "event": "TRIP_CONFIRMED", "dist_m": 3910.0, "fare_kes": 295.0, "rating": 4}),
        )
        rt = self.db.get_trip("TR-RATE-1")
        self.assertEqual(rt["status"], "COMPLETED")
        self.assertEqual(rt["rider_rating"], 4)

    def test_users_drivers_nearby_cabs_and_passenger_booking_flow(self) -> None:
        # 1. Seeded users & drivers exist, with CAB-01 hardware terminal online
        users = self.client.get("/api/users").get_json()
        drivers = self.client.get("/api/drivers?lat=-1.2797&lon=36.8161").get_json()
        self.assertGreaterEqual(len(users), 3)
        self.assertGreaterEqual(len(drivers), 4)
        self.assertIn("dist_km", drivers[0])
        self.assertIn("eta_min", drivers[0])

        # 2. Register a new passenger user and a new driver cab
        u_resp = self.client.post("/api/users", json={"name": "Kelvin Mutua", "phone": "+254 790 112 233"})
        self.assertEqual(u_resp.status_code, 200)
        uid = u_resp.get_json()["user"]["user_id"]

        d_resp = self.client.post(
            "/api/drivers",
            json={"name": "John Njoroge", "phone": "+254 720 445 566", "vehicle_model": "Toyota Vitz", "plate": "KDP 909Z"},
        )
        self.assertEqual(d_resp.status_code, 200)
        did = d_resp.get_json()["driver"]["driver_id"]
        self.client.patch(f"/api/drivers/{did}", json={"online": True})

        # 3. Estimate custom Nairobi route
        est = self.client.post(
            "/api/trips/estimate",
            json={"origin_lat": -1.2797, "origin_lon": 36.8161, "dest_lat": -1.26085, "dest_lon": 36.8019},
        ).get_json()
        self.assertGreater(est["est_fare_kes"], 200)
        self.assertGreater(len(est["nearby_cabs"]), 0)

        # 4. Passenger requests specific cab -> dispatches over MQTT & links user + driver
        req = self.client.post(
            "/api/trips/request",
            json={
                "user_id": uid,
                "driver_id": did,
                "pickup_label": "UoN Main",
                "dropoff_label": "Sarit Centre",
                "origin_lat": -1.2797,
                "origin_lon": 36.8161,
                "dest_lat": -1.26085,
                "dest_lon": 36.8019,
            },
        )
        self.assertEqual(req.status_code, 200)
        body = req.get_json()
        tid = body["trip"]["trip_id"]
        self.assertEqual(body["trip"]["driver_id"], did)
        self.assertEqual(body["trip"]["user_id"], uid)
        self.assertEqual(body["trip"]["passenger"], "Kelvin Mutua")
        self.assertEqual(body["trip"]["label"], "UoN Main -> Sarit Centre")

        # 5. Driver accepts, arrives, starts, completes -> driver busy flips 1 -> 0
        a1 = self.client.post(f"/api/drivers/{did}/trips/{tid}/action", json={"action": "ACCEPT"}).get_json()
        self.assertEqual(a1["trip"]["status"], "EN_ROUTE_PICKUP")
        self.assertEqual(a1["driver"]["busy"], 1)

        a2 = self.client.post(f"/api/drivers/{did}/trips/{tid}/action", json={"action": "ARRIVED"}).get_json()
        self.assertEqual(a2["trip"]["status"], "AT_PICKUP")

        a3 = self.client.post(f"/api/drivers/{did}/trips/{tid}/action", json={"action": "START"}).get_json()
        self.assertEqual(a3["trip"]["status"], "IN_TRANSIT")

        a4 = self.client.post(f"/api/drivers/{did}/trips/{tid}/action", json={"action": "COMPLETE"}).get_json()
        self.assertEqual(a4["trip"]["status"], "COMPLETED")
        self.assertEqual(a4["driver"]["busy"], 0)

        # 6. Hardware ESP32-S3 MQTT DRIVER_OFFLINE / DRIVER_ONLINE updates CAB-01 directly
        self.mqtt.handle_incoming(TOPIC_STATUS, json.dumps({"trip_id": "CAB", "event": "DRIVER_OFFLINE"}))
        self.assertEqual(self.db.get_driver("CAB-01")["online"], 0)
        self.mqtt.handle_incoming(TOPIC_STATUS, json.dumps({"trip_id": "CAB", "event": "DRIVER_ONLINE", "net": "SIM800L_2G"}))
        self.assertEqual(self.db.get_driver("CAB-01")["online"], 1)


if __name__ == "__main__":
    unittest.main()
