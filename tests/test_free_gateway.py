import base64
import json
import os
import runpy
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from app import create_app
from database import DispatchDB
from local_gateway import Gateway
from mqtt_bridge import TOPIC_HISTORY

class FreeGatewayTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.path=Path(self.temp.name)/'cloud.db'
        self.app=create_app(db_path=self.path,start_mqtt=False);self.app.testing=True
        self.client=self.app.test_client();self.db=self.app.config['DISPATCH_DB']
        self.gateway=Gateway('https://example.pythonanywhere.com','admin','test-only',Path(self.temp.name)/'spool.db')
        def api(path,body=None):
            result=self.client.get(path) if body is None else self.client.post(path,json=body)
            self.assertEqual(result.status_code,200);return result.get_json()
        self.gateway.api=api
    def tearDown(self):
        self.gateway.spool.close();self.app.config['MQTT_BRIDGE'].stop();self.db.close();self.temp.cleanup()
    def upload(self):
        return json.dumps(dict(device_id='test-cab',request_id='upload-1',op='upload',record=dict(
            id='sms-1',revision=1,kind='sms',direction='in',peer='123',name='',text='offline message',
            occurred_at='Boot 1 +10s',status='received',unread=True,duration=0)))
    def test_offline_spool_then_cloud_commit_then_mqtt_ack(self):
        self.gateway.save_incoming(TOPIC_HISTORY,self.upload())
        self.assertEqual(self.db.history_page('test-cab')['records'],[])
        self.gateway.flush_incoming()
        self.assertEqual(len(self.db.history_page('test-cab')['records']),1)
        self.assertEqual(self.gateway.spool.execute('SELECT count(*) FROM incoming').fetchone()[0],0)
        rows=self.db.pending_mqtt();self.assertEqual(json.loads(rows[0]['payload'])['op'],'ack')
        class Broker:
            sent=[]
            def publish(self,*args,**kwargs):self.sent.append((args,kwargs))
        broker=Broker();self.gateway.flush_outgoing(broker)
        self.assertEqual(len(broker.sent),1);self.assertEqual(self.db.pending_mqtt(),[])
        self.gateway.save_incoming(rows[0]['topic'],rows[0]['payload'])
        self.assertEqual(self.gateway.spool.execute('SELECT count(*) FROM incoming').fetchone()[0],0)
    def test_lost_http_response_retries_without_duplicate_history(self):
        self.gateway.save_incoming(TOPIC_HISTORY,self.upload())
        normal=self.gateway.api
        def lost_reply(path,body=None):normal(path,body);raise OSError('response lost')
        self.gateway.api=lost_reply
        with self.assertRaises(OSError):self.gateway.flush_incoming()
        self.assertEqual(self.gateway.spool.execute('SELECT count(*) FROM incoming').fetchone()[0],1)
        self.gateway.api=normal;self.gateway.flush_incoming()
        self.assertEqual(len(self.db.history_page('test-cab')['records']),1)
    def test_cloud_outbox_survives_new_database_connection(self):
        id=self.db.enqueue_mqtt('uon/cab/nav/test','payload')
        reopened=DispatchDB(self.path)
        try:self.assertEqual(reopened.pending_mqtt()[0]['id'],id)
        finally:reopened.close()
    def test_gateway_presence_and_bad_input(self):
        self.client.post('/api/gateway/heartbeat',json={'connected':True})
        self.assertTrue(self.client.get('/api/health').get_json()['mqtt_connected'])
        self.client.post('/api/gateway/heartbeat',json={'connected':False})
        self.assertFalse(self.client.get('/api/health').get_json()['mqtt_connected'])
        self.assertEqual(self.client.post('/api/gateway/incoming',json={'topic':'other/topic','payload':'x'}).status_code,400)
        self.assertEqual(self.client.post('/api/gateway/ack',json={'ids':['x']}).status_code,400)
    def test_wsgi_requires_login_and_free_mode_does_not_start_mqtt(self):
        env={'CAB_DB_PATH':str(Path(self.temp.name)/'wsgi.db'),'CAB_ADMIN_PASSWORD':'test-password',
             'CAB_GATEWAY_MODE':'1','CAB_MQTT_START':'0','CAB_REQUIRE_AUTH':'1','CAB_ADMIN_USER':'admin'}
        with patch.dict(os.environ,env):
            module=runpy.run_path(str(Path(__file__).resolve().parents[1]/'wsgi.py'))
            application=module['application'];client=application.test_client()
            self.assertEqual(client.get('/api/dashboard').status_code,401)
            auth='Basic '+base64.b64encode(b'admin:test-password').decode()
            self.assertEqual(client.get('/api/dashboard',headers={'Authorization':auth}).status_code,200)
            self.assertEqual(client.get('/healthz').status_code,200)
            self.assertTrue(client.get('/api/health',headers={'Authorization':auth}).get_json()['polling'])
            self.assertFalse(application.config['MQTT_BRIDGE'].connected)
            module['close_application']()

if __name__=='__main__':unittest.main()
