"""One-process WSGI entry point for a persistent VM/container deployment."""
import atexit
import os
import secrets
from pathlib import Path
from flask import Response, request
from app import BACKEND_DIR, create_app

# Private deployment settings, never committed/uploaded with source archives.
env_file = BACKEND_DIR / ".env"
if env_file.exists():
    for line in env_file.read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            if key.strip().startswith(("CAB_", "MQTT_")):
                os.environ.setdefault(key.strip(), value.strip())

path = Path(os.environ.get("CAB_DB_PATH", str(BACKEND_DIR / "cab_dispatch.db")))
path.parent.mkdir(parents=True, exist_ok=True)
application = create_app(db_path=path, start_mqtt=os.environ.get("CAB_MQTT_START", "0" if os.environ.get("CAB_GATEWAY_MODE") == "1" else "1") == "1")
username = os.environ.get("CAB_ADMIN_USER", "admin")
password = os.environ.get("CAB_ADMIN_PASSWORD", "")
require_auth = os.environ.get("CAB_REQUIRE_AUTH", "1") == "1"
if require_auth and not password:
    application.config["MQTT_BRIDGE"].stop()
    application.config["DISPATCH_DB"].close()
    raise RuntimeError("Set CAB_ADMIN_PASSWORD before starting a public deployment")

@application.before_request
def deployment_access_control():
    if not require_auth or request.path == "/healthz":
        return None
    auth = request.authorization
    if (auth and auth.type == "basic"
        and secrets.compare_digest((auth.username or "").encode(), username.encode())
        and secrets.compare_digest((auth.password or "").encode(), password.encode())):
        return None
    return Response("Sign in to the cab backend", 401,
                    {"WWW-Authenticate": 'Basic realm="Cab backend", charset="UTF-8"'})

@application.route("/healthz")
def deployment_health():
    return {"ok": True}

_closed = False
def close_application():
    global _closed
    if not _closed:
        _closed = True
        application.config["MQTT_BRIDGE"].stop()
        application.config["DISPATCH_DB"].close()
atexit.register(close_application)
