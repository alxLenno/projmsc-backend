"""Run the local bridge for the configured PythonAnywhere backend."""
import os
import signal
from pathlib import Path
from local_gateway import Gateway
root=Path(__file__).resolve().parent
settings=root / '.env'
if settings.exists():
    for line in settings.read_text().splitlines():
        if line.strip() and not line.lstrip().startswith('#') and '=' in line:
            key,value=line.split('=',1)
            if key.strip().startswith(('CAB_', 'MQTT_')):
                os.environ.setdefault(key.strip(),value.strip())
gateway=Gateway(os.environ.get('CAB_SERVER_URL','https://projmsc.pythonanywhere.com'),
                os.environ.get('CAB_ADMIN_USER','admin'),os.environ.get('CAB_ADMIN_PASSWORD',''),
                root/'gateway_pending.db')
signal.signal(signal.SIGINT,lambda *_:setattr(gateway,'stopping',True))
signal.signal(signal.SIGTERM,lambda *_:setattr(gateway,'stopping',True))
gateway.run()
