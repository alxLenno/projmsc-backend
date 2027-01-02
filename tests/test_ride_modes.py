import json
import tempfile
import unittest
from pathlib import Path
from app import create_app
from mqtt_bridge import TOPIC_STATUS

class RideModeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.app = create_app(db_path=Path(self.tmp.name)/'test.db', start_mqtt=False, mock_mqtt=True)
        self.db = self.app.config['DISPATCH_DB']
        self.client = self.app.test_client()
    def tearDown(self):
        self.app.config['MQTT_BRIDGE'].stop(); self.db.close(); self.tmp.cleanup()
    def report(self, mode, valid=True, **extra):
        payload = dict(event='DRIVER_HEARTBEAT', driver_id='CAB-01', busy=False,
                       drive_mode=mode, location_valid=valid, lat=-1.27, lon=36.81)
        payload.update(extra)
        self.app.config['MQTT_BRIDGE'].handle_incoming(TOPIC_STATUS, json.dumps(payload))
    def book(self, mode, **extra):
        return self.client.post('/api/trips/request', json=dict(preset='trip1', ride_mode=mode, **extra))
    def test_matching_mode_is_saved_in_trip_and_dispatch(self):
        for mode in ['REAL','SIM']:
            self.report(mode)
            r=self.book(mode)
            self.assertEqual(r.status_code,200)
            self.assertEqual(r.json['trip']['ride_mode'],mode)
            self.assertEqual(self.db.get_driver('CAB-01')['drive_mode'],mode)
    def test_wrong_mode_preferred_and_nearest_are_rejected(self):
        self.report('SIM')
        self.assertEqual(self.book('REAL').status_code,409)
        self.assertEqual(self.book('REAL',driver_id='CAB-01').status_code,409)
        self.assertEqual(self.db.list_trips(),[])
    def test_no_fix_is_not_bookable_and_mode_change_does_not_relabel_coordinates(self):
        self.report('SIM')
        self.report('REAL',False)
        self.assertFalse(self.db.get_driver('CAB-01')['location_valid'])
        self.assertEqual(self.book('REAL').status_code,409)
        self.report('REAL')
        self.assertEqual(self.book('REAL').status_code,200)
    def test_old_firmware_is_unknown_and_invalid_modes_rejected(self):
        self.db.record_driver_presence('CAB-01')
        self.assertEqual(self.db.get_driver('CAB-01')['drive_mode'],'UNKNOWN')
        self.assertEqual(self.book('REAL').status_code,409)
        for mode in ['GPS',{},[],True]:
            self.assertEqual(self.book(mode).status_code,400)
    def test_missing_or_invalid_coordinates_are_not_current(self):
        for values in [dict(lat=None),dict(lon=500),dict(lat='-1.2')]:
            self.report('REAL',**values)
            self.assertFalse(self.db.get_driver('CAB-01')['location_valid'])
    def test_legacy_heartbeat_preserves_known_mode(self):
        self.report('SIM')
        self.app.config['MQTT_BRIDGE'].handle_incoming(TOPIC_STATUS,json.dumps(dict(event='DRIVER_HEARTBEAT',driver_id='CAB-01')))
        self.assertEqual(self.db.get_driver('CAB-01')['drive_mode'],'SIM')
