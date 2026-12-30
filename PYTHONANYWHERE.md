PythonAnywhere free deployment

Use Python 3.13 with Flask and Flask-Cors. Set CAB_GATEWAY_MODE=1, CAB_MQTT_START=0, CAB_ADMIN_USER, CAB_ADMIN_PASSWORD and CAB_DB_PATH in a private backend/.env file. Import application from backend/wsgi.py in the PythonAnywhere WSGI configuration. Keep the database outside the Git checkout. Run local_gateway.py on a computer with CAB_SERVER_URL and the same backend credentials for continuous MQTT synchronization. The web app does not start an MQTT thread in free gateway mode.
