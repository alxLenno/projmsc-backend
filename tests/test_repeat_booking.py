import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from app import create_app

class RepeatBookingTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.app=create_app(db_path=Path(self.tmp.name)/'test.db',start_mqtt=False,mock_mqtt=True)
        self.client=self.app.test_client();self.db=self.app.config['DISPATCH_DB']
        self.db.record_driver_presence('CAB-01')
    def tearDown(self):
        self.app.config['MQTT_BRIDGE'].stop();self.db.close();self.tmp.cleanup()
    def book(self,lat=-1.2797,lon=36.8161):
        return self.client.post('/api/trips/request',json={'user_id':'USR-01','origin_lat':lat,'origin_lon':lon,
            'dest_lat':-1.26,'dest_lon':36.8,'pickup_label':'New pickup','dropoff_label':'New destination'})
    def test_existing_passenger_can_book_again_with_changed_pickup_same_second(self):
        users=len(self.db.list_users())
        with patch('app.time.time',return_value=time.time()):
            first=self.book().get_json()['trip']
            second=self.book(-1.29,36.82).get_json()['trip']
        self.assertNotEqual(first['trip_id'],second['trip_id'])
        self.assertLessEqual(len(second['trip_id']),23)
        self.assertEqual(first['user_id'],second['user_id'])
        self.assertEqual(self.db.get_trip(first['trip_id'])['origin_lat'],-1.2797)
        self.assertEqual(self.db.get_trip(second['trip_id'])['origin_lat'],-1.29)
        self.assertEqual(len(self.db.list_users()),users)
        dashboard=self.client.get('/api/dashboard?user_id=USR-01').get_json()
        self.assertEqual(dashboard['passenger_trips'][0]['trip_id'],second['trip_id'])
    def test_passenger_history_is_scoped_before_global_limit(self):
        trip=self.book().get_json()['trip']
        for i in range(55):
            self.db.upsert_trip(trip_id=f'OTHER-{i}',label='Other rider',passenger='Someone else',phone='',user_id='USR-02')
        dashboard=self.client.get('/api/dashboard?user_id=USR-01').get_json()
        self.assertEqual(len(dashboard['trips']),30)
        self.assertEqual([t['trip_id'] for t in dashboard['passenger_trips']],[trip['trip_id']])
    def test_older_ride_updated_does_not_replace_latest_booking(self):
        first=self.book().get_json()['trip'];second=self.book(-1.29,36.82).get_json()['trip']
        self.db.cancel_trip(first['trip_id'],cancelled_by='PASSENGER',reason='Previous ride')
        self.assertEqual(self.db.list_passenger_trips('USR-01')[0]['trip_id'],second['trip_id'])
    def test_existing_passenger_receives_clear_unavailable_error(self):
        self.db.record_driver_presence('CAB-01',False)
        response=self.book();self.assertEqual(response.status_code,409)
        self.assertIn('No online',response.get_json()['error'])
