"""MQTT <-> authenticated HTTPS gateway for PythonAnywhere Free.

Run on a computer that stays online. Incoming traffic is spooled locally until
PythonAnywhere accepts it. The cloud database remains authoritative.
"""
import base64
import json
import os
import signal
import sqlite3
import time
import urllib.request
from pathlib import Path
from mqtt_bridge import MiniMqttClient

class Gateway:
    def __init__(self, server, username, password, spool_path):
        if not server.startswith('https://'):
            raise ValueError('Use an HTTPS PythonAnywhere URL')
        self.server=server.rstrip('/')
        self.auth='Basic '+base64.b64encode((username+':'+password).encode()).decode()
        self.spool=sqlite3.connect(spool_path)
        self.spool.execute('CREATE TABLE IF NOT EXISTS incoming (id INTEGER PRIMARY KEY, topic TEXT, payload TEXT)')
        self.spool.commit()
        self.echoes={}
        self.stopping=False
    def api(self,path,body=None):
        data=None if body is None else json.dumps(body).encode()
        req=urllib.request.Request(self.server+path,data=data,headers={'Authorization':self.auth,'Content-Type':'application/json'})
        with urllib.request.urlopen(req,timeout=15) as response:
            return json.load(response)
    def save_incoming(self,topic,payload):
        key=(topic,payload)
        if self.echoes.get(key,0)>time.monotonic():return
        self.spool.execute('INSERT INTO incoming(topic,payload) VALUES (?,?)',(topic,payload));self.spool.commit()
    def flush_incoming(self):
        for id,topic,payload in self.spool.execute('SELECT * FROM incoming ORDER BY id LIMIT 10').fetchall():
            result=self.api('/api/gateway/incoming',dict(topic=topic,payload=payload))
            if not result.get('ok'):break
            self.spool.execute('DELETE FROM incoming WHERE id=?',(id,));self.spool.commit()
    def flush_outgoing(self,client):
        rows=self.api('/api/gateway/outbox').get('messages',[])
        for row in rows:
            self.echoes[(row['topic'],row['payload'])]=time.monotonic()+30
            client.publish(row['topic'],row['payload'],retain=bool(row['retain']))
            self.api('/api/gateway/ack',{'ids':[row['id']]})
        now=time.monotonic();self.echoes={key:until for key,until in self.echoes.items() if until>now}
    def run(self):
        while not self.stopping:
            client=MiniMqttClient(os.environ.get('MQTT_HOST','broker.emqx.io'),int(os.environ.get('MQTT_PORT','1883')))
            try:
                client.connect();client.subscribe('uon/cab/nav/#')
                print('MQTT connected; forwarding to PythonAnywhere over HTTPS.',flush=True)
                last_sync=last_ping=last_heartbeat=0
                while not self.stopping:
                    incoming=client.read_publish(timeout_s=.2)
                    if incoming:self.save_incoming(*incoming)
                    now=time.monotonic()
                    if now-last_sync>=2:
                        try:self.flush_incoming();self.flush_outgoing(client)
                        except Exception as exc:print('Cloud retry queued:',type(exc).__name__,flush=True)
                        last_sync=now
                    if now-last_heartbeat>=10:
                        try:self.api('/api/gateway/heartbeat',{'connected':True})
                        except Exception:pass
                        last_heartbeat=now
                    if now-last_ping>=20:client.ping();last_ping=now
            except Exception as exc:
                print('MQTT reconnect pending:',type(exc).__name__,flush=True)
                try:self.api('/api/gateway/heartbeat',{'connected':False})
                except Exception:pass
                time.sleep(3)
            finally:client.close()
        self.spool.close()

def main():
    server=os.environ.get('CAB_SERVER_URL','')
    password=os.environ.get('CAB_ADMIN_PASSWORD','')
    if not server or not password:raise SystemExit('Set CAB_SERVER_URL and CAB_ADMIN_PASSWORD first')
    path=Path(os.environ.get('CAB_GATEWAY_SPOOL',str(Path(__file__).with_name('gateway_pending.db'))))
    gateway=Gateway(server,os.environ.get('CAB_ADMIN_USER','admin'),password,path)
    signal.signal(signal.SIGINT,lambda *_:setattr(gateway,'stopping',True))
    signal.signal(signal.SIGTERM,lambda *_:setattr(gateway,'stopping',True))
    gateway.run()
if __name__=='__main__':main()
