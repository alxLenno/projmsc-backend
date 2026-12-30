import json
import tempfile
import unittest
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from app import create_app
from database import DispatchDB
from mqtt_bridge import TOPIC_HISTORY

class HistoryTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.path=Path(self.tmp.name)/'history.db'
        self.app=create_app(db_path=self.path,mock_mqtt=True)
        self.db=self.app.config['DISPATCH_DB'];self.bridge=self.app.config['MQTT_BRIDGE']
    def tearDown(self):
        self.bridge.stop();self.db.close();self.tmp.cleanup()
    def record(self,id='sms-1',revision=1,**changes):
        value=dict(id=id,revision=revision,kind='sms',direction='in',peer='+254700000001',name='',
                   text='Hello "driver"\nSecond line',occurred_at='2026-12-29 10:00:00 UTC',
                   status='received',duration=0,unread=True)
        value.update(changes);return value
    def request(self,op,**fields):
        self.bridge.handle_incoming(TOPIC_HISTORY,json.dumps(dict(op=op,device_id='cab-a',request_id='request-1',**fields)))
        return [json.loads(p) for t,p,_ in self.bridge.published_history if t=='uon/cab/nav/history/cab-a/reply']
    def test_upload_is_committed_before_ack_and_survives_reopen(self):
        replies=self.request('upload',record=self.record())
        self.assertEqual(replies[-1]['op'],'ack')
        other=DispatchDB(self.path)
        try:self.assertEqual(other.history_page('cab-a')['records'][0]['text'],self.record()['text'])
        finally:other.close()
    def test_replay_is_idempotent_and_old_revision_cannot_overwrite_read_state(self):
        first=self.db.upsert_history('cab-a',self.record())
        repeated=self.db.upsert_history('cab-a',self.record())
        self.assertEqual(first['server_seq'],repeated['server_seq'])
        changed=self.db.upsert_history('cab-a',self.record(revision=2,unread=False))
        self.db.upsert_history('cab-a',self.record())
        rows=self.db.history_page('cab-a')['records']
        self.assertEqual(len(rows),1);self.assertFalse(rows[0]['unread'])
        self.assertGreater(changed['server_seq'],first['server_seq'])
    def test_conflicting_revision_has_no_ack_and_keeps_original(self):
        self.db.upsert_history('cab-a',self.record())
        self.assertEqual(self.request('upload',record=self.record(text='changed without revision')),[])
        self.assertEqual(self.db.history_page('cab-a')['records'][0]['text'],self.record()['text'])
    def test_bad_data_has_no_positive_ack(self):
        for update in [dict(id='../file'),dict(revision=0),dict(revision=True),dict(text='x'*512),dict(kind='invalid'),dict(unread='yes')]:
            self.assertEqual(self.request('upload',record=self.record(**update)),[])
        self.assertEqual(self.db.history_page('cab-a')['records'],[])
    def test_incremental_pages_are_scoped_and_include_updated_old_records(self):
        for i in range(6):self.db.upsert_history('cab-a',self.record(id=f'sms-{i}'))
        self.db.upsert_history('cab-b',self.record(id='private-b'))
        first=self.db.history_page('cab-a',limit=4)
        self.assertTrue(first['more']);self.assertEqual(len(first['records']),4)
        second=self.db.history_page('cab-a',first['cursor'],4)
        self.assertEqual(len(second['records']),2);self.assertFalse(second['more'])
        self.db.upsert_history('cab-a',self.record(id='sms-0',revision=2,unread=False))
        updated=self.db.history_page('cab-a',second['cursor'],4)
        self.assertEqual([r['id'] for r in updated['records']],['sms-0'])
        self.assertEqual(self.db.history_page('cab-c')['records'],[])
    def test_fetch_finishes_with_cursor_after_all_records(self):
        self.db.upsert_history('cab-a',self.record())
        replies=self.request('fetch',cursor=0)
        self.assertEqual([p['op'] for p in replies],['record','done'])
        self.assertEqual(replies[-1]['cursor'],replies[0]['record']['server_seq'])
    def test_calls_missed_outgoing_and_read_changes_round_trip(self):
        self.db.upsert_history('cab-a',self.record(id='call-1',kind='call',status='missed',text='',duration=0))
        self.db.upsert_history('cab-a',self.record(id='call-2',kind='call',direction='out',status='completed',duration=35,unread=False))
        page=self.app.test_client().get('/api/devices/cab-a/history').get_json()
        self.assertEqual([r['status'] for r in page['records']],['missed','completed'])
        self.assertEqual(page['records'][1]['duration'],35)
        self.assertEqual(self.app.test_client().get('/api/devices/cab-a/history?after=-1').status_code,400)

    def test_clear_is_a_synced_tombstone_not_a_reappearing_old_message(self):
        self.db.upsert_history('cab-a',self.record())
        self.db.upsert_history('cab-a',self.record(revision=2,deleted=True,unread=False))
        self.db.upsert_history('cab-a',self.record())
        rows=self.db.history_page('cab-a')['records']
        self.assertTrue(rows[0]['deleted'])

if __name__=='__main__':unittest.main()
