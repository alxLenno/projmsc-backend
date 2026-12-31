PythonAnywhere free deployment

Use Python 3.13 with Flask and Flask-Cors. Set CAB_GATEWAY_MODE=1, CAB_MQTT_START=0, CAB_ADMIN_USER, CAB_ADMIN_PASSWORD and CAB_DB_PATH in a private backend/.env file. Import application from backend/wsgi.py in the PythonAnywhere WSGI configuration. Keep the database outside the Git checkout. Run local_gateway.py on a computer with CAB_SERVER_URL and the same backend credentials for continuous MQTT synchronization. The web app does not start an MQTT thread in free gateway mode.

Live gateway on the development Mac

run_pythonanywhere_gateway.py loads private .env settings and uses the cloud URL https://projmsc.pythonanywhere.com by default. The installed com.projmsc.gateway login service restarts the bridge and uses the installed certifi CA bundle for verified HTTPS. MQTT syncing requires this Mac to remain awake and online. Logs are in ~/Library/Logs/projmsc-gateway.log. ESP32 standby heartbeats run every 30 seconds; server driver presence expires after 90 seconds. Physical GPS coordinates are sent only while a fresh fix is available.
