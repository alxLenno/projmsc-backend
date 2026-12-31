import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from app import create_app
from database import DispatchDB
from mqtt_bridge import TOPIC_DROPOFF, TOPIC_STATUS

class DriverPresenceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.app = create_app(db_path=Path(self.tmp.name)/"test.db", start_mqtt=False)
        self.db = self.app.config["DISPATCH_DB"]
        self.client = self.app.test_client()
    def tearDown(self):
        self.app.config["MQTT_BRIDGE"].stop()
        self.db.close()
        self.tmp.cleanup()
    def test_seeded_drivers_are_not_available(self):
        self.assertFalse(any(d["online"] for d in self.db.list_drivers()))
        r=self.client.post("/api/trips/request", json={"preset":"trip1"})
        self.assertEqual(r.status_code,409)
        self.assertEqual(self.db.list_trips(),[])
        self.assertEqual(self.db.pending_mqtt(),[])
    def test_presence_expires_despite_unrelated_edits(self):
        with patch("database.time.time",return_value=1000):
            self.db.record_driver_presence("CAB-01")
            self.assertTrue(self.db.get_driver("CAB-01")["available"])
        with patch("database.time.time",return_value=1091):
            self.db.update_driver_state("CAB-01",road="edited")
            self.assertFalse(self.db.get_driver("CAB-01")["online"])
            self.assertIsNone(self.db.pick_available_driver(0,0))
    def test_preferred_offline_or_busy_driver_is_rejected(self):
        self.db.record_driver_presence("CAB-01")
        self.assertIsNone(self.db.pick_available_driver(0,0,"CAB-02"))
        self.db.update_driver_state("CAB-01",busy=True)
        self.assertIsNone(self.db.pick_available_driver(0,0,"CAB-01"))
        self.assertIsNone(self.db.pick_available_driver(0,0))
    def test_heartbeat_updates_presence_and_position_without_fake_trip(self):
        mqtt=self.app.config["MQTT_BRIDGE"]
        mqtt.handle_incoming(TOPIC_STATUS,json.dumps({"event":"DRIVER_HEARTBEAT","driver_id":"CAB-01","lat":-1.2,"lon":36.8}))
        self.assertTrue(self.db.get_driver("CAB-01")["available"])
        self.assertEqual(self.db.get_driver("CAB-01")["lat"],-1.2)
        self.assertEqual(self.db.list_trips(),[])
        mqtt.handle_incoming(TOPIC_STATUS,json.dumps({"event":"DRIVER_OFFLINE","driver_id":"CAB-01"}))
        self.assertFalse(self.db.get_driver("CAB-01")["available"])
    def test_registration_does_not_prove_presence(self):
        d=self.db.upsert_driver("Test","","Test","TEST",driver_id="CAB-NEW")
        self.assertFalse(d["available"])
        self.client.patch("/api/drivers/CAB-NEW",json={"online":True})
        self.assertTrue(self.db.get_driver("CAB-NEW")["available"])

    def test_cancelled_dispatch_is_not_replayed_on_reconnect(self):
        self.db.record_driver_presence("CAB-01")
        response=self.client.post("/api/trips/request",json={"preset":"trip1","trip_id":"TR-OLD"})
        self.assertEqual(response.status_code,200)
        self.client.post("/api/trips/TR-OLD/cancel",json={"by":"PASSENGER"})
        self.assertFalse(any(r["topic"]=="uon/cab/nav/dispatch" for r in self.db.pending_mqtt()))

    def test_idle_device_heartbeat_clears_stale_trip_without_settling_it(self):
        self.db.record_driver_presence("CAB-01")
        self.db.upsert_trip(trip_id="STALE",label="Old",passenger="Rider",phone="",status="IN_TRANSIT")
        self.db.update_driver_state("CAB-01",busy=True,active_trip_id="STALE")
        self.app.config["MQTT_BRIDGE"].handle_incoming(TOPIC_STATUS,json.dumps({
            "event":"DRIVER_HEARTBEAT","driver_id":"CAB-01","busy":False,"active_trip_id":""}))
        driver=self.db.get_driver("CAB-01")
        self.assertTrue(driver["available"]);self.assertEqual(driver["active_trip_id"],"")
        self.assertFalse(self.db.get_trip("STALE")["payment_confirmed"])
        self.assertEqual(self.db.get_trip("STALE")["status"],"IN_TRANSIT")
        booking=self.client.post("/api/trips/request",json={"preset":"trip1","user_id":"USR-01"})
        self.assertEqual(booking.status_code,200)
    def test_active_or_legacy_heartbeat_does_not_release_a_real_trip(self):
        mqtt=self.app.config["MQTT_BRIDGE"]
        self.db.record_driver_presence("CAB-01")
        self.db.update_driver_state("CAB-01",busy=True,active_trip_id="REAL-TRIP")
        for event in ["DRIVER_HEARTBEAT","DRIVER_ONLINE"]:
            mqtt.handle_incoming(TOPIC_STATUS,json.dumps({"event":event,"driver_id":"CAB-01"}))
            self.assertFalse(self.db.get_driver("CAB-01")["available"])
        mqtt.handle_incoming(TOPIC_STATUS,json.dumps({"event":"DRIVER_HEARTBEAT","driver_id":"CAB-01","busy":True,"active_trip_id":"REAL-TRIP"}))
        self.assertFalse(self.db.get_driver("CAB-01")["available"])
        self.assertEqual(self.db.get_driver("CAB-01")["active_trip_id"],"REAL-TRIP")

    def test_s3_geofence_makes_driver_available_before_payment(self):
        mqtt=self.app.config["MQTT_BRIDGE"]
        self.client.patch("/api/settings",json={"auto_mpesa_ack":False})
        with patch("database.time.time",return_value=1000):
            self.db.record_driver_presence("CAB-01")
            r1=self.client.post("/api/trips/request",json={"preset":"trip1","trip_id":"TR-GEO-1"})
            self.assertEqual(r1.status_code,200)
            mqtt.handle_incoming(TOPIC_STATUS,json.dumps({"trip_id":"TR-GEO-1","event":"S1_START"}))
            self.assertFalse(self.db.get_driver("CAB-01")["available"])
        with patch("database.time.time",return_value=1300):
            mqtt.handle_incoming(TOPIC_DROPOFF,json.dumps({
                "trip_id":"TR-GEO-1","driver_id":"CAB-01","event":"DEST_GEOFENCE_400M",
                "lat":-1.2921,"lon":36.7876,"dist_m":4500,"fare_kes":310,"road":"Ngong Road"
            }))
            self.assertEqual(self.db.get_trip("TR-GEO-1")["payment_confirmed"],0)
            self.assertTrue(self.db.get_driver("CAB-01")["available"])
            r2=self.client.post("/api/trips/request",json={"preset":"trip2","trip_id":"TR-GEO-2"})
            self.assertEqual(r2.status_code,200)

    def test_idle_heartbeat_closes_orphaned_pickup_but_keeps_dispatched(self):
        mqtt=self.app.config["MQTT_BRIDGE"]
        self.db.record_driver_presence("CAB-01")
        self.db.upsert_trip(trip_id="ORPHAN-PICKUP",label="Old",passenger="Mercy",phone="",status="EN_ROUTE_PICKUP",driver_id="CAB-01")
        self.db.upsert_trip(trip_id="PENDING-REQ",label="New",passenger="Mercy",phone="",status="DISPATCHED",driver_id="CAB-01")
        self.db.update_driver_state("CAB-01",busy=True,active_trip_id="ORPHAN-PICKUP")
        mqtt.handle_incoming(TOPIC_STATUS,json.dumps({
            "event":"DRIVER_ONLINE","driver_id":"CAB-01","busy":False,"active_trip_id":""
        }))
        self.assertEqual(self.db.get_trip("ORPHAN-PICKUP")["status"],"CANCELLED")
        self.assertEqual(self.db.get_trip("PENDING-REQ")["status"],"DISPATCHED")
        self.assertTrue(self.db.get_driver("CAB-01")["available"])
