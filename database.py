"""SQLite persistence layer for the Nairobi Offline-First Cab Dispatch Backend.

Stores trips, 2-way driver/passenger messages, Nairobi roadblock hazards,
S4 SOS emergency alerts, and raw MQTT telemetry byte logs for thesis evaluation.
"""

from __future__ import annotations

import json
import math
import os
import re
import secrets
import sqlite3
import string
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


DEFAULT_DB_PATH = Path(__file__).resolve().parent / "cab_dispatch.db"

NAIROBI_PRESETS: Dict[str, Dict[str, Any]] = {
    "trip1": {
        "trip_id": "TR-NBO-001",
        "label": "UoN -> Westlands",
        "origin": [-1.27970, 36.81610],
        "dest": [-1.26085, 36.80190],
        "est_dist_km": 3.8,
        "est_fare_kes": 285.0,
    },
    "trip2": {
        "trip_id": "TR-NBO-002",
        "label": "CBD (KICC) -> Kilimani",
        "origin": [-1.28860, 36.82330],
        "dest": [-1.29210, 36.78760],
        "est_dist_km": 4.8,
        "est_fare_kes": 325.0,
    },
    "trip3": {
        "trip_id": "TR-NBO-003",
        "label": "Westlands -> Upper Hill",
        "origin": [-1.26460, 36.80170],
        "dest": [-1.30050, 36.80700],
        "est_dist_km": 6.8,
        "est_fare_kes": 415.0,
    },
    "trip4": {
        "trip_id": "TR-NBO-004",
        "label": "Kilimani -> Lavington",
        "origin": [-1.29210, 36.78760],
        "dest": [-1.27850, 36.76890],
        "est_dist_km": 3.9,
        "est_fare_kes": 290.0,
    },
    "trip5": {
        "trip_id": "TR-NBO-005",
        "label": "Parklands -> Upper Hill",
        "origin": [-1.26150, 36.81850],
        "dest": [-1.29880, 36.81420],
        "est_dist_km": 6.3,
        "est_fare_kes": 395.0,
    },
}


NAIROBI_LANDMARKS: List[Dict[str, Any]] = [
    {"id": "uon", "name": "University of Nairobi (Main)", "lat": -1.27970, "lon": 36.81610},
    {"id": "westlands", "name": "Westlands (Sarit Centre)", "lat": -1.26085, "lon": 36.80190},
    {"id": "kicc", "name": "Nairobi CBD (KICC)", "lat": -1.28860, "lon": 36.82330},
    {"id": "kilimani", "name": "Kilimani (Yaya Centre)", "lat": -1.29210, "lon": 36.78760},
    {"id": "lavington", "name": "Lavington Mall", "lat": -1.27850, "lon": 36.76890},
    {"id": "upperhill", "name": "Upper Hill (Kenyatta Hosp)", "lat": -1.30050, "lon": 36.80700},
    {"id": "parklands", "name": "Parklands (Aga Khan)", "lat": -1.26150, "lon": 36.81850},
    {"id": "ngongrd", "name": "Junction Mall (Ngong Rd)", "lat": -1.29890, "lon": 36.76230},
]

DEFAULT_DRIVERS: List[Dict[str, Any]] = [
    {
        "driver_id": "CAB-01",
        "name": "Lennox K. (ESP32-S3 Cab)",
        "phone": "+254 794 401 700",
        "vehicle_model": "Toyota Fielder • Silver",
        "plate": "KDJ 412M",
        "rating": 4.9,
        "online": 1,
        "busy": 0,
        "is_hardware_terminal": 1,
        "lat": -1.28150,
        "lon": 36.81720,
        "road": "University Way, CBD",
        "net_mode": "SIM800L_2G",
    },
    {
        "driver_id": "CAB-02",
        "name": "Samuel Mwangi",
        "phone": "+254 722 310 984",
        "vehicle_model": "Mazda Demio • Pearl White",
        "plate": "KDM 884C",
        "rating": 4.8,
        "online": 1,
        "busy": 0,
        "is_hardware_terminal": 0,
        "lat": -1.26540,
        "lon": 36.80450,
        "road": "Waiyaki Way, Westlands",
        "net_mode": "SIM800L_2G",
    },
    {
        "driver_id": "CAB-03",
        "name": "Peter Otieno",
        "phone": "+254 714 609 221",
        "vehicle_model": "Nissan Note • Blue",
        "plate": "KDL 209R",
        "rating": 4.7,
        "online": 1,
        "busy": 0,
        "is_hardware_terminal": 0,
        "lat": -1.29120,
        "lon": 36.79180,
        "road": "Argwings Kodhek Rd, Kilimani",
        "net_mode": "SIM800L_2G",
    },
    {
        "driver_id": "CAB-04",
        "name": "Esther Wanjiru",
        "phone": "+254 705 883 140",
        "vehicle_model": "Honda Fit • Charcoal",
        "plate": "KDN 531K",
        "rating": 4.9,
        "online": 0,
        "busy": 0,
        "is_hardware_terminal": 0,
        "lat": -1.29840,
        "lon": 36.81290,
        "road": "Hospital Rd, Upper Hill",
        "net_mode": "OFFLINE",
    },
]

DEFAULT_USERS: List[Dict[str, Any]] = [
    {
        "user_id": "USR-01",
        "name": "Mercy Wambui",
        "phone": "+254 711 408 920",
        "home_label": "University of Nairobi (Main)",
        "home_lat": -1.27970,
        "home_lon": 36.81610,
        "rating": 4.9,
    },
    {
        "user_id": "USR-02",
        "name": "Brian Ochieng",
        "phone": "+254 722 891 045",
        "home_label": "Kilimani (Yaya Centre)",
        "home_lat": -1.29210,
        "home_lon": 36.78760,
        "rating": 4.8,
    },
    {
        "user_id": "USR-03",
        "name": "Amina Wanjiku",
        "phone": "+254 712 340 811",
        "home_label": "Nairobi CBD (KICC)",
        "home_lat": -1.28860,
        "home_lon": 36.82330,
        "rating": 5.0,
    },
]


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1 = math.radians(lat1)
    p2 = math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2.0) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2.0) ** 2
    return 2.0 * r * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))


def estimate_nairobi_trip(
    olat: float, olon: float, dlat: float, dlon: float
) -> Tuple[float, int, float]:
    """Estimate road distance (km), duration (min), and fare (KES) matching ESP32 nav_engine."""
    straight_km = haversine_km(olat, olon, dlat, dlon)
    road_km = round(max(0.8, straight_km * 1.28), 2)
    est_min = max(4, int(round((road_km / 24.0) * 60.0)))
    fare_kes = round(max(200.0, 100.0 + road_km * 45.0 + est_min * 4.0), 0)
    return road_km, est_min, fare_kes


def now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def generate_mpesa_receipt() -> str:
    """Generate a realistic 10-character Safaricom M-PESA Business Till receipt code."""
    alphabet = string.ascii_uppercase + string.digits
    return "TL" + "".join(secrets.choice(alphabet) for _ in range(8))


def generate_pickup_pin() -> str:
    """Generate a 4-digit Uber/Bolt-style rider pickup verification PIN."""
    return f"{secrets.randbelow(9000) + 1000}"


DRIVER_PRESENCE_TTL = 90


class DispatchDB:
    def __init__(self, db_path: str | Path = DEFAULT_DB_PATH) -> None:
        self.db_path = str(db_path)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _init_schema(self) -> None:
        with self._lock:
            cur = self._conn.cursor()
            cur.executescript(
                """
                PRAGMA journal_mode=WAL;

                CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS users (
                    user_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    phone TEXT NOT NULL,
                    home_label TEXT NOT NULL DEFAULT 'University of Nairobi (Main)',
                    home_lat REAL NOT NULL DEFAULT -1.27970,
                    home_lon REAL NOT NULL DEFAULT 36.81610,
                    rating REAL NOT NULL DEFAULT 5.0,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS drivers (
                    driver_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    phone TEXT NOT NULL,
                    vehicle_model TEXT NOT NULL,
                    plate TEXT NOT NULL,
                    rating REAL NOT NULL DEFAULT 4.9,
                    online INTEGER NOT NULL DEFAULT 1,
                    busy INTEGER NOT NULL DEFAULT 0,
                    is_hardware_terminal INTEGER NOT NULL DEFAULT 0,
                    lat REAL NOT NULL DEFAULT -1.28150,
                    lon REAL NOT NULL DEFAULT 36.81720,
                    road TEXT NOT NULL DEFAULT 'Nairobi CBD',
                    net_mode TEXT NOT NULL DEFAULT 'SIM800L_2G',
                    active_trip_id TEXT NOT NULL DEFAULT '',
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS trips (
                    trip_id TEXT PRIMARY KEY,
                    label TEXT NOT NULL,
                    passenger TEXT NOT NULL,
                    phone TEXT NOT NULL,
                    origin_lat REAL NOT NULL DEFAULT 0.0,
                    origin_lon REAL NOT NULL DEFAULT 0.0,
                    dest_lat REAL NOT NULL DEFAULT 0.0,
                    dest_lon REAL NOT NULL DEFAULT 0.0,
                    est_dist_km REAL NOT NULL DEFAULT 0.0,
                    est_fare_kes REAL NOT NULL DEFAULT 0.0,
                    actual_dist_m REAL NOT NULL DEFAULT 0.0,
                    final_fare_kes REAL NOT NULL DEFAULT 0.0,
                    status TEXT NOT NULL DEFAULT 'DISPATCHED',
                    last_road TEXT NOT NULL DEFAULT '',
                    payment_confirmed INTEGER NOT NULL DEFAULT 0,
                    payment_ref TEXT NOT NULL DEFAULT '',
                    payment_method TEXT NOT NULL DEFAULT 'M-PESA_TILL',
                    pickup_pin TEXT NOT NULL DEFAULT '',
                    rider_rating INTEGER NOT NULL DEFAULT 0,
                    cancel_reason TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    trip_id TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    sender TEXT NOT NULL,
                    phone TEXT NOT NULL DEFAULT '',
                    body TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS mqtt_outbox (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    topic TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    retain INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS gateway_state (
                    id INTEGER PRIMARY KEY CHECK(id=1),
                    last_seen REAL NOT NULL,
                    connected INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS comms_history (
                    device_id TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    server_seq INTEGER NOT NULL,
                    payload TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY(device_id, event_id)
                );
                CREATE INDEX IF NOT EXISTS comms_history_cursor
                    ON comms_history(device_id, server_seq);
                CREATE TABLE IF NOT EXISTS comms_history_changes (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    device_id TEXT NOT NULL,
                    event_id TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS hazards (
                    hazard_id TEXT PRIMARY KEY,
                    lat REAL NOT NULL,
                    lon REAL NOT NULL,
                    road TEXT NOT NULL,
                    hazard_type TEXT NOT NULL,
                    source TEXT NOT NULL DEFAULT 'DISPATCH',
                    active INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS sos_alerts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    trip_id TEXT NOT NULL,
                    lat REAL NOT NULL,
                    lon REAL NOT NULL,
                    speed_kmh REAL NOT NULL DEFAULT 0.0,
                    road TEXT NOT NULL DEFAULT '',
                    status TEXT NOT NULL DEFAULT 'ACTIVE',
                    created_at TEXT NOT NULL,
                    resolved_at TEXT NOT NULL DEFAULT ''
                );

                CREATE TABLE IF NOT EXISTS telemetry_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    topic TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    payload_bytes INTEGER NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )
            # Safe migration for existing SQLite files created before v2/v3 columns
            cols = {r["name"] for r in cur.execute("PRAGMA table_info(trips)").fetchall()}
            if "pickup_pin" not in cols:
                cur.execute("ALTER TABLE trips ADD COLUMN pickup_pin TEXT NOT NULL DEFAULT ''")
            if "rider_rating" not in cols:
                cur.execute("ALTER TABLE trips ADD COLUMN rider_rating INTEGER NOT NULL DEFAULT 0")
            if "cancel_reason" not in cols:
                cur.execute("ALTER TABLE trips ADD COLUMN cancel_reason TEXT NOT NULL DEFAULT ''")
            if "driver_id" not in cols:
                cur.execute("ALTER TABLE trips ADD COLUMN driver_id TEXT NOT NULL DEFAULT 'CAB-01'")
            if "user_id" not in cols:
                cur.execute("ALTER TABLE trips ADD COLUMN user_id TEXT NOT NULL DEFAULT ''")

            driver_cols = {r["name"] for r in cur.execute("PRAGMA table_info(drivers)").fetchall()}
            if "last_seen" not in driver_cols:
                cur.execute("ALTER TABLE drivers ADD COLUMN last_seen REAL")
            for column, definition in (("drive_mode", "TEXT NOT NULL DEFAULT 'UNKNOWN'"),
                                       ("location_valid", "INTEGER NOT NULL DEFAULT 0")):
                if column not in driver_cols:
                    cur.execute(f"ALTER TABLE drivers ADD COLUMN {column} {definition}")
            if "ride_mode" not in cols:
                cur.execute("ALTER TABLE trips ADD COLUMN ride_mode TEXT NOT NULL DEFAULT 'UNKNOWN'")
            ts = now_iso()
            for drv in DEFAULT_DRIVERS:
                cur.execute(
                    """
                    INSERT OR IGNORE INTO drivers(
                        driver_id, name, phone, vehicle_model, plate, rating,
                        online, busy, is_hardware_terminal, lat, lon, road, net_mode,
                        active_trip_id, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?)
                    """,
                    (
                        drv["driver_id"], drv["name"], drv["phone"], drv["vehicle_model"],
                        drv["plate"], drv["rating"], drv["online"], drv["busy"],
                        drv["is_hardware_terminal"], drv["lat"], drv["lon"], drv["road"],
                        drv["net_mode"], ts,
                    ),
                )
            for usr in DEFAULT_USERS:
                cur.execute(
                    """
                    INSERT OR IGNORE INTO users(
                        user_id, name, phone, home_label, home_lat, home_lon, rating, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        usr["user_id"], usr["name"], usr["phone"], usr["home_label"],
                        usr["home_lat"], usr["home_lon"], usr["rating"], ts,
                    ),
                )

            defaults = {
                "auto_mpesa_ack": "true",
                "driver_online": "true",
                "till_number": os.environ.get("MPESA_TILL_NUMBER", "842910"),
                "business_name": os.environ.get("MPESA_BUSINESS_NAME", "NAIROBI CAB OPS"),
            }
            for k, v in defaults.items():
                cur.execute("INSERT OR IGNORE INTO settings(key, value) VALUES (?, ?)", (k, v))
            self._conn.commit()

    # --- Settings ---
    def get_settings(self) -> Dict[str, Any]:
        with self._lock:
            rows = self._conn.execute("SELECT key, value FROM settings").fetchall()
            raw = {r["key"]: r["value"] for r in rows}
            return {
                "auto_mpesa_ack": raw.get("auto_mpesa_ack", "true").lower() == "true",
                "driver_online": raw.get("driver_online", "true").lower() == "true",
                "till_number": raw.get("till_number", "842910"),
                "business_name": raw.get("business_name", "NAIROBI CAB OPS"),
                "receipt_only_mode": True,  # Security invariant: terminal never receives Till balance or withdrawal access
            }

    def update_settings(
        self,
        auto_mpesa_ack: Optional[bool] = None,
        driver_online: Optional[bool] = None,
        till_number: Optional[str] = None,
        business_name: Optional[str] = None,
    ) -> Dict[str, Any]:
        with self._lock:
            if auto_mpesa_ack is not None:
                self._conn.execute(
                    "INSERT OR REPLACE INTO settings(key, value) VALUES ('auto_mpesa_ack', ?)",
                    ("true" if auto_mpesa_ack else "false",),
                )
            if driver_online is not None:
                self._conn.execute(
                    "INSERT OR REPLACE INTO settings(key, value) VALUES ('driver_online', ?)",
                    ("true" if driver_online else "false",),
                )
            if till_number is not None and till_number.strip():
                self._conn.execute(
                    "INSERT OR REPLACE INTO settings(key, value) VALUES ('till_number', ?)",
                    (till_number.strip(),),
                )
            if business_name is not None and business_name.strip():
                self._conn.execute(
                    "INSERT OR REPLACE INTO settings(key, value) VALUES ('business_name', ?)",
                    (business_name.strip(),),
                )
            self._conn.commit()
        return self.get_settings()

    # --- Users (Passengers) ---
    def list_users(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM users ORDER BY user_id ASC").fetchall()
            return [dict(r) for r in rows]

    def get_user(self, user_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute("SELECT * FROM users WHERE user_id = ?", (user_id,)).fetchone()
            return dict(row) if row else None

    def upsert_user(
        self,
        name: str,
        phone: str,
        user_id: Optional[str] = None,
        home_label: str = "University of Nairobi (Main)",
        home_lat: float = -1.27970,
        home_lon: float = 36.81610,
    ) -> Dict[str, Any]:
        ts = now_iso()
        with self._lock:
            uid = user_id or f"USR-{secrets.randbelow(900) + 100}"
            existing = self.get_user(uid)
            if existing:
                self._conn.execute(
                    """
                    UPDATE users SET name=?, phone=?, home_label=?, home_lat=?, home_lon=?
                    WHERE user_id=?
                    """,
                    (name, phone, home_label, home_lat, home_lon, uid),
                )
            else:
                self._conn.execute(
                    """
                    INSERT INTO users(user_id, name, phone, home_label, home_lat, home_lon, rating, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, 5.0, ?)
                    """,
                    (uid, name, phone, home_label, home_lat, home_lon, ts),
                )
            self._conn.commit()
            return self.get_user(uid)  # type: ignore[return-value]

    # --- Drivers & Cabs ---
    def list_drivers(
        self, near_lat: Optional[float] = None, near_lon: Optional[float] = None
    ) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM drivers ORDER BY is_hardware_terminal DESC, online DESC, busy ASC, driver_id ASC"
            ).fetchall()
            out = [self._driver_presence(dict(r)) for r in rows]
        if near_lat is not None and near_lon is not None:
            for d in out:
                dist_km = round(haversine_km(near_lat, near_lon, float(d["lat"]), float(d["lon"])), 2)
                d["dist_km"] = dist_km
                d["eta_min"] = max(2, int(round((dist_km * 1.25 / 24.0) * 60.0)))
            out.sort(key=lambda x: (0 if (x["online"] and not x["busy"]) else 1, x["dist_km"]))
        return out

    def get_driver(self, driver_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute("SELECT * FROM drivers WHERE driver_id = ?", (driver_id,)).fetchone()
            return self._driver_presence(dict(row)) if row else None

    @staticmethod
    def _driver_presence(driver):
        seen = driver.get("last_seen")
        age = time.time() - seen if seen is not None else None
        driver["online"] = int(bool(driver["online"] and age is not None and 0 <= age < DRIVER_PRESENCE_TTL))
        driver["available"] = bool(driver["online"] and not driver["busy"])
        driver["presence_age_s"] = round(age, 1) if age is not None else None
        return driver

    def record_driver_presence(self, driver_id, online=True):
        with self._lock:
            self._conn.execute("UPDATE drivers SET online=?, last_seen=? WHERE driver_id=?",
                               (int(online), time.time(), driver_id))
            self._conn.commit()

    def upsert_driver(
        self,
        name: str,
        phone: str,
        vehicle_model: str,
        plate: str,
        driver_id: Optional[str] = None,
        lat: float = -1.28150,
        lon: float = 36.81720,
        road: str = "Nairobi CBD",
        online: bool = True,
        is_hardware_terminal: bool = False,
    ) -> Dict[str, Any]:
        ts = now_iso()
        with self._lock:
            did = driver_id or f"CAB-{secrets.randbelow(90) + 10}"
            existing = self.get_driver(did)
            if existing:
                self._conn.execute(
                    """
                    UPDATE drivers
                    SET name=?, phone=?, vehicle_model=?, plate=?, lat=?, lon=?, road=?, online=?, updated_at=?
                    WHERE driver_id=?
                    """,
                    (name, phone, vehicle_model, plate, lat, lon, road, 1 if online else 0, ts, did),
                )
            else:
                self._conn.execute(
                    """
                    INSERT INTO drivers(
                        driver_id, name, phone, vehicle_model, plate, rating,
                        online, busy, is_hardware_terminal, lat, lon, road, net_mode,
                        active_trip_id, updated_at
                    ) VALUES (?, ?, ?, ?, ?, 4.9, ?, 0, ?, ?, ?, ?, ?, '', ?)
                    """,
                    (
                        did, name, phone, vehicle_model, plate,
                        1 if online else 0, 1 if is_hardware_terminal else 0,
                        lat, lon, road, "SIM800L_2G" if online else "OFFLINE", ts,
                    ),
                )
            self._conn.commit()
            return self.get_driver(did)  # type: ignore[return-value]

    def update_driver_state(
        self,
        driver_id: str,
        online: Optional[bool] = None,
        busy: Optional[bool] = None,
        lat: Optional[float] = None,
        lon: Optional[float] = None,
        road: Optional[str] = None,
        net_mode: Optional[str] = None,
        active_trip_id: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        ts = now_iso()
        with self._lock:
            drv = self.get_driver(driver_id)
            if not drv:
                return None
            new_online = drv["online"] if online is None else (1 if online else 0)
            new_busy = drv["busy"] if busy is None else (1 if busy else 0)
            new_lat = drv["lat"] if lat is None else float(lat)
            new_lon = drv["lon"] if lon is None else float(lon)
            new_road = drv["road"] if road is None else road
            new_net = drv["net_mode"] if net_mode is None else net_mode
            if online is False and net_mode is None:
                new_net = "OFFLINE"
            elif online is True and (net_mode is None) and drv["net_mode"] == "OFFLINE":
                new_net = "SIM800L_2G"
            new_tid = drv["active_trip_id"] if active_trip_id is None else active_trip_id
            self._conn.execute(
                """
                UPDATE drivers
                SET online=?, busy=?, lat=?, lon=?, road=?, net_mode=?, active_trip_id=?, updated_at=?
                WHERE driver_id=?
                """,
                (new_online, new_busy, new_lat, new_lon, new_road, new_net, new_tid, ts, driver_id),
            )
            if drv["is_hardware_terminal"] and online is not None:
                self._conn.execute(
                    "INSERT OR REPLACE INTO settings(key, value) VALUES ('driver_online', ?)",
                    ("true" if online else "false",),
                )
            self._conn.commit()
            return self.get_driver(driver_id)

    def pick_available_driver(
        self,
        origin_lat: float,
        origin_lon: float,
        preferred_driver_id: Optional[str] = None,
        ride_mode: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        def eligible(driver):
            return bool(driver and driver["available"] and
                        (ride_mode is None or (driver["drive_mode"] == ride_mode and driver["location_valid"])))
        if preferred_driver_id:
            drv = self.get_driver(preferred_driver_id)
            return drv if eligible(drv) else None
        cabs = self.list_drivers(near_lat=origin_lat, near_lon=origin_lon)
        for c in cabs:
            if eligible(c) and c["is_hardware_terminal"]:
                return c
        for c in cabs:
            if eligible(c):
                return c
        return None

    # --- Trips ---
    def upsert_trip(
        self,
        trip_id: str,
        label: str,
        passenger: str,
        phone: str,
        origin_lat: float = 0.0,
        origin_lon: float = 0.0,
        dest_lat: float = 0.0,
        dest_lon: float = 0.0,
        est_dist_km: float = 0.0,
        est_fare_kes: float = 0.0,
        status: str = "DISPATCHED",
        pickup_pin: Optional[str] = None,
        driver_id: str = "CAB-01",
        user_id: str = "",
        ride_mode: Optional[str] = None,
    ) -> Dict[str, Any]:
        ts = now_iso()
        pin = pickup_pin or generate_pickup_pin()
        with self._lock:
            existing = self._conn.execute(
                "SELECT trip_id, pickup_pin, driver_id, user_id FROM trips WHERE trip_id = ?", (trip_id,)
            ).fetchone()
            if existing:
                pin_val = pickup_pin or existing["pickup_pin"] or pin
                drv_val = driver_id or existing["driver_id"] or "CAB-01"
                usr_val = user_id or existing["user_id"] or ""
                self._conn.execute(
                    """
                    UPDATE trips
                    SET label=?, passenger=?, phone=?, origin_lat=?, origin_lon=?,
                        dest_lat=?, dest_lon=?, est_dist_km=?, est_fare_kes=?,
                        status=?, pickup_pin=?, driver_id=?, user_id=?, updated_at=?
                    WHERE trip_id=?
                    """,
                    (
                        label, passenger, phone, origin_lat, origin_lon,
                        dest_lat, dest_lon, est_dist_km, est_fare_kes,
                        status, pin_val, drv_val, usr_val, ts, trip_id,
                    ),
                )
            else:
                self._conn.execute(
                    """
                    INSERT INTO trips(
                        trip_id, label, passenger, phone, origin_lat, origin_lon,
                        dest_lat, dest_lon, est_dist_km, est_fare_kes,
                        status, pickup_pin, driver_id, user_id, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        trip_id, label, passenger, phone, origin_lat, origin_lon,
                        dest_lat, dest_lon, est_dist_km, est_fare_kes,
                        status, pin, driver_id or "CAB-01", user_id or "", ts, ts,
                    ),
                )
            if ride_mode in {"REAL", "SIM"}:
                self._conn.execute("UPDATE trips SET ride_mode=? WHERE trip_id=?", (ride_mode, trip_id))
            self._conn.commit()
            return self.get_trip(trip_id)  # type: ignore[return-value]

    def get_trip(self, trip_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute("SELECT * FROM trips WHERE trip_id = ?", (trip_id,)).fetchone()
            return dict(row) if row else None

    def list_trips(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM trips ORDER BY updated_at DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(r) for r in rows]

    def list_passenger_trips(self, user_id: str, limit: int = 50) -> List[Dict[str, Any]]:
        # A passenger's history must not disappear behind other users' global activity.
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM trips WHERE user_id=? ORDER BY created_at DESC, rowid DESC LIMIT ?",
                (user_id, limit),
            ).fetchall()
            return [dict(row) for row in rows]

    def record_trip_status_event(self, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        event = str(payload.get("event") or "STATUS")
        driver_id = str(payload.get("driver_id") or "CAB-01")
        net = payload.get("net")
        if event == "DRIVER_OFFLINE":
            self.record_driver_presence(driver_id, False)
        else:
            self.record_driver_presence(driver_id)
        if event in {"HEARTBEAT", "DRIVER_HEARTBEAT", "LOCATION", "DRIVER_LOCATION", "DRIVER_ONLINE"}:
            mode = payload.get("drive_mode")
            valid_location = payload.get("location_valid")
            if isinstance(mode, str) and mode in {"REAL", "SIM"}:
                with self._lock:
                    # Never relabel the previous mode's coordinates as the new source.
                    self._conn.execute("UPDATE drivers SET location_valid=CASE WHEN drive_mode=? THEN location_valid ELSE 0 END, drive_mode=? WHERE driver_id=?",
                                       (mode, mode, driver_id))
                    if type(valid_location) is bool:
                        lat, lon = payload.get("lat"), payload.get("lon")
                        coordinates_ok = (type(lat) in (int, float) and type(lon) in (int, float) and
                                          math.isfinite(lat) and math.isfinite(lon) and -90 <= lat <= 90 and -180 <= lon <= 180)
                        self._conn.execute("UPDATE drivers SET location_valid=? WHERE driver_id=?", (int(valid_location and coordinates_ok), driver_id))
                    self._conn.commit()
            # Only an explicit device state can clear a previous busy trip. Older
            # position-only packets must not make a genuinely active driver available.
            busy = payload.get("busy") if type(payload.get("busy")) is bool else None
            active_id = None
            if busy is False:
                active_id = ""
            elif busy is True and isinstance(payload.get("active_trip_id"), str):
                active_id = payload["active_trip_id"][:48]
            self.update_driver_state(driver_id, online=True, busy=busy, active_trip_id=active_id,
                                     lat=payload.get("lat"), lon=payload.get("lon"),
                                     road=payload.get("road"), net_mode=payload.get("net"))
            if busy is False and active_id == "":
                # If the device explicitly reports idle (no active ride), close any orphaned pre-trip
                # pickup states (EN_ROUTE_PICKUP / AT_PICKUP) that were abandoned across a reboot/flash.
                # Leave DISPATCHED (waiting in queue) and IN_TRANSIT (unpaid ride audit) untouched.
                with self._lock:
                    self._conn.execute(
                        """
                        UPDATE trips
                        SET status='CANCELLED',
                            cancel_reason='Driver returned to standby',
                            updated_at=?
                        WHERE driver_id=? AND status IN ('EN_ROUTE_PICKUP', 'AT_PICKUP')
                        """,
                        (now_iso(), driver_id),
                    )
                    self._conn.commit()
            if event == "DRIVER_ONLINE":
                self.update_settings(driver_online=True)
            return None
        if event == "DRIVER_OFFLINE":
            self.update_settings(driver_online=False)
            self.update_driver_state(driver_id, online=False, busy=False, net_mode="OFFLINE")
            return None

        trip_id = str(payload.get("trip_id") or "TR-UNKNOWN")
        ts = now_iso()
        with self._lock:
            existing = self.get_trip(trip_id)
            if not existing:
                existing = self.upsert_trip(
                    trip_id=trip_id,
                    label=str(payload.get("label") or "ESP32 Active Trip"),
                    passenger=str(payload.get("passenger") or "Nairobi Rider"),
                    phone=str(payload.get("phone") or ""),
                    est_dist_km=round(float(payload.get("dist_m", 0.0)) / 1000.0, 2),
                    est_fare_kes=float(payload.get("fare_kes", 0.0)),
                    status="EN_ROUTE_PICKUP" if event == "S1_START" else event,
                    driver_id=driver_id,
                )
            eff_driver = existing.get("driver_id") or driver_id
            if event == "S1_START":
                dist_m = float(payload.get("dist_m", 0.0))
                # Close any older unstarted pickup left behind on this driver so only one pickup is active
                self._conn.execute(
                    """
                    UPDATE trips
                    SET status='CANCELLED',
                        cancel_reason='Superseded by new trip',
                        updated_at=?
                    WHERE driver_id=? AND trip_id<>? AND status IN ('EN_ROUTE_PICKUP', 'AT_PICKUP')
                    """,
                    (ts, eff_driver, trip_id),
                )
                self._conn.execute(
                    "UPDATE trips SET status='EN_ROUTE_PICKUP', est_dist_km=CASE WHEN ?>0 THEN ?/1000.0 ELSE est_dist_km END, updated_at=? WHERE trip_id=?",
                    (dist_m, dist_m, ts, trip_id),
                )
                self.update_driver_state(eff_driver, online=True, busy=True, active_trip_id=trip_id)
            elif event == "ARRIVED_PICKUP":
                self._conn.execute(
                    "UPDATE trips SET status='AT_PICKUP', updated_at=? WHERE trip_id=?",
                    (ts, trip_id),
                )
                self.update_driver_state(
                    eff_driver,
                    online=True,
                    busy=True,
                    lat=existing.get("origin_lat") or None,
                    lon=existing.get("origin_lon") or None,
                    active_trip_id=trip_id,
                )
            elif event == "TRIP_STARTED":
                self._conn.execute(
                    "UPDATE trips SET status='IN_TRANSIT', updated_at=? WHERE trip_id=?",
                    (ts, trip_id),
                )
                self.update_driver_state(eff_driver, online=True, busy=True, active_trip_id=trip_id)
            elif event == "REQUEST_EXPIRED":
                self._conn.execute(
                    "UPDATE trips SET status='EXPIRED', cancel_reason='No response (20s timeout)', updated_at=? WHERE trip_id=?",
                    (ts, trip_id),
                )
                self.update_driver_state(eff_driver, busy=False, active_trip_id="")
            elif event == "TRIP_CONFIRMED":
                dist_m = float(payload.get("dist_m", 0.0))
                fare_kes = float(payload.get("fare_kes", 0.0))
                rating = int(payload.get("rating", 5) or 5)
                self._conn.execute(
                    """
                    UPDATE trips
                    SET status='COMPLETED',
                        actual_dist_m=CASE WHEN ?>0 THEN ? ELSE actual_dist_m END,
                        final_fare_kes=CASE WHEN ?>0 THEN ? ELSE final_fare_kes END,
                        rider_rating=?,
                        payment_confirmed=1,
                        updated_at=?
                    WHERE trip_id=?
                    """,
                    (dist_m, dist_m, fare_kes, fare_kes, rating, ts, trip_id),
                )
                self.update_driver_state(
                    eff_driver,
                    busy=False,
                    lat=existing.get("dest_lat") or None,
                    lon=existing.get("dest_lon") or None,
                    active_trip_id="",
                )
            self._conn.commit()
            return self.get_trip(trip_id)

    def cancel_trip(self, trip_id: str, cancelled_by: str = "PASSENGER", reason: str = "") -> Dict[str, Any]:
        ts = now_iso()
        why = f"{cancelled_by}: {reason}" if reason else f"Cancelled by {cancelled_by}"
        with self._lock:
            existing = self.get_trip(trip_id)
            if not existing:
                existing = self.upsert_trip(
                    trip_id=trip_id,
                    label="Cancelled Trip",
                    passenger="Nairobi Rider",
                    phone="",
                    status="CANCELLED",
                )
            self._conn.execute(
                "UPDATE trips SET status='CANCELLED', cancel_reason=?, updated_at=? WHERE trip_id=?",
                (why, ts, trip_id),
            )
            eff_driver = existing.get("driver_id") or "CAB-01"
            self.update_driver_state(eff_driver, busy=False, active_trip_id="")
            self._conn.commit()
            return self.get_trip(trip_id)  # type: ignore[return-value]

    def record_dropoff_geofence(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        trip_id = str(payload.get("trip_id") or "TR-UNKNOWN")
        dist_m = float(payload.get("dist_m", 0.0))
        fare_kes = float(payload.get("fare_kes", 0.0))
        road = str(payload.get("road") or "")
        lat = float(payload.get("lat", 0.0))
        lon = float(payload.get("lon", 0.0))
        ts = now_iso()
        with self._lock:
            if not self.get_trip(trip_id):
                self.upsert_trip(
                    trip_id=trip_id,
                    label=f"Drop-off @ {road or 'Nairobi'}",
                    passenger="Nairobi Rider",
                    phone="",
                    dest_lat=lat,
                    dest_lon=lon,
                    est_dist_km=round(dist_m / 1000.0, 2),
                    est_fare_kes=fare_kes,
                    status="S3_GEOFENCE",
                )
            self._conn.execute(
                """
                UPDATE trips
                SET status=CASE WHEN payment_confirmed=1 THEN 'PAID' ELSE 'S3_GEOFENCE' END,
                    actual_dist_m=?,
                    final_fare_kes=?,
                    last_road=?,
                    updated_at=?
                WHERE trip_id=?
                """,
                (dist_m, fare_kes, road, ts, trip_id),
            )
            trip_row = self.get_trip(trip_id)
            eff_driver = (trip_row.get("driver_id") if trip_row else None) or str(payload.get("driver_id") or "CAB-01")
            # Entering the 400m S3 drop-off geofence wakes the driver online and ready for next back-to-back ride!
            self.record_driver_presence(eff_driver, True)
            self.update_driver_state(
                eff_driver,
                online=True,
                busy=False,
                lat=lat if lat != 0.0 else None,
                lon=lon if lon != 0.0 else None,
                road=road or None,
                active_trip_id="",
            )
            self._conn.commit()
            return self.get_trip(trip_id)  # type: ignore[return-value]

    def confirm_trip_payment(
        self,
        trip_id: str,
        fare_kes: Optional[float] = None,
        method: str = "M-PESA_TILL",
        receipt: Optional[str] = None,
    ) -> Dict[str, Any]:
        ts = now_iso()
        ref = receipt or generate_mpesa_receipt()
        with self._lock:
            trip = self.get_trip(trip_id)
            if not trip:
                trip = self.upsert_trip(
                    trip_id=trip_id,
                    label="Settled Trip",
                    passenger="Nairobi Rider",
                    phone="",
                    est_fare_kes=fare_kes or 0.0,
                    status="PAID",
                )
            settled_fare = fare_kes if fare_kes is not None else (
                trip["final_fare_kes"] if trip["final_fare_kes"] > 0 else trip["est_fare_kes"]
            )
            self._conn.execute(
                """
                UPDATE trips
                SET status=CASE WHEN status='COMPLETED' THEN 'COMPLETED' ELSE 'PAID' END,
                    final_fare_kes=?,
                    payment_confirmed=1,
                    payment_ref=?,
                    payment_method=?,
                    updated_at=?
                WHERE trip_id=?
                """,
                (settled_fare, ref, method, ts, trip_id),
            )
            eff_driver = trip.get("driver_id") or "CAB-01"
            self.update_driver_state(eff_driver, busy=False, active_trip_id="")
            self._conn.commit()
            return self.get_trip(trip_id)  # type: ignore[return-value]

    # --- Messages ---
    def add_message(
        self,
        trip_id: str,
        direction: str,
        event_type: str,
        sender: str,
        body: str,
        phone: str = "",
    ) -> Dict[str, Any]:
        ts = now_iso()
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT INTO messages(trip_id, direction, event_type, sender, phone, body, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (trip_id, direction, event_type, sender, phone, body, ts),
            )
            self._conn.commit()
            row = self._conn.execute("SELECT * FROM messages WHERE id = ?", (cur.lastrowid,)).fetchone()
            return dict(row)

    def list_messages(self, limit: int = 80) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM messages ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(r) for r in rows]

    # Durable transport queue shared by WSGI workers and an optional local MQTT gateway.
    def enqueue_mqtt(self, topic: str, payload: str, retain: bool = False) -> int:
        with self._lock, self._conn:
            cur = self._conn.execute("INSERT INTO mqtt_outbox(topic,payload,retain,created_at) VALUES (?,?,?,?)",
                                     (topic, payload, int(retain), now_iso()))
            return cur.lastrowid

    def pending_mqtt(self, limit: int = 20) -> List[Dict[str, Any]]:
        with self._lock:
            rows = [dict(row) for row in self._conn.execute("SELECT * FROM mqtt_outbox ORDER BY id LIMIT ?", (limit,))]
            pending = []
            for row in rows:
                if row["topic"] == "uon/cab/nav/dispatch":
                    try:
                        trip = self.get_trip(json.loads(row["payload"])["trip_id"])
                    except (ValueError, KeyError, TypeError):
                        trip = None
                    if not trip or trip["status"] != "DISPATCHED":
                        self.ack_mqtt([row["id"]])
                        continue
                pending.append(row)
            return pending

    def ack_mqtt(self, ids: List[int]) -> None:
        if not ids or len(ids) > 100 or any(type(i) is not int or i <= 0 for i in ids):
            raise ValueError("Invalid outbox IDs")
        with self._lock, self._conn:
            self._conn.executemany("DELETE FROM mqtt_outbox WHERE id=?", [(i,) for i in ids])

    def gateway_heartbeat(self, connected: bool) -> None:
        with self._lock, self._conn:
            self._conn.execute("INSERT OR REPLACE INTO gateway_state(id,last_seen,connected) VALUES (1,?,?)",
                               (time.time(), int(connected)))

    def gateway_connected(self) -> bool:
        with self._lock:
            row = self._conn.execute("SELECT * FROM gateway_state WHERE id=1").fetchone()
        return bool(row and row['connected'] and time.time() - row['last_seen'] < 30)

    # --- Device inbox / call history: application ACK only after SQLite commit ---
    @staticmethod
    def validate_history_device(device_id: str) -> str:
        if not isinstance(device_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,48}", device_id):
            raise ValueError("Invalid device_id")
        return device_id

    def upsert_history(self, device_id: str, record: Dict[str, Any]) -> Dict[str, Any]:
        self.validate_history_device(device_id)
        if not isinstance(record, dict):
            raise ValueError("Record must be an object")
        limits = {"id": 48, "kind": 8, "direction": 8, "peer": 32,
                  "name": 28, "text": 511, "occurred_at": 32, "status": 16}
        data = {}
        for field, limit in limits.items():
            value = record.get(field, "")
            if not isinstance(value, str) or len(value) > limit or "\x00" in value:
                raise ValueError("Invalid " + field)
            data[field] = value
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,48}", data["id"]):
            raise ValueError("Invalid event id")
        if data["kind"] not in ("sms", "call") or data["direction"] not in ("in", "out"):
            raise ValueError("Invalid record type or direction")
        if data["status"] not in ("received", "sent", "failed", "ringing", "dialing", "active",
                                  "completed", "missed", "declined", "unanswered", "interrupted"):
            raise ValueError("Invalid record status")
        for field in ("revision", "duration"):
            value = record.get(field, 1 if field == "revision" else 0)
            if type(value) is not int or value < (1 if field == "revision" else 0) or value > 4294967295:
                raise ValueError("Invalid " + field)
            data[field] = value
        if type(record.get("unread", False)) is not bool:
            raise ValueError("Invalid unread flag")
        data["unread"] = record.get("unread", False)
        if type(record.get("deleted", False)) is not bool:
            raise ValueError("Invalid deleted flag")
        data["deleted"] = record.get("deleted", False)
        encoded = json.dumps(data, sort_keys=True, separators=(",", ":"))
        with self._lock, self._conn:
            old = self._conn.execute("SELECT * FROM comms_history WHERE device_id=? AND event_id=?",
                                     (device_id, data["id"])).fetchone()
            if old and old["revision"] >= data["revision"]:
                if old["revision"] == data["revision"] and old["payload"] != encoded:
                    raise ValueError("Conflicting content for existing revision")
                return dict(json.loads(old["payload"]), server_seq=old["server_seq"])
            cur = self._conn.execute("INSERT INTO comms_history_changes(device_id,event_id) VALUES (?,?)",
                                     (device_id, data["id"]))
            seq = cur.lastrowid
            self._conn.execute("""INSERT INTO comms_history VALUES (?,?,?,?,?,?)
                ON CONFLICT(device_id,event_id) DO UPDATE SET revision=excluded.revision,
                server_seq=excluded.server_seq,payload=excluded.payload,updated_at=excluded.updated_at""",
                (device_id, data["id"], data["revision"], seq, encoded, now_iso()))
        return dict(data, server_seq=seq)

    def history_page(self, device_id: str, after: int = 0, limit: int = 4) -> Dict[str, Any]:
        self.validate_history_device(device_id)
        if type(after) is not int or after < 0:
            raise ValueError("Invalid history cursor")
        limit = max(1, min(40, int(limit)))
        with self._lock:
            rows = self._conn.execute("""SELECT payload, server_seq FROM comms_history
                WHERE device_id=? AND server_seq>? ORDER BY server_seq LIMIT ?""",
                (device_id, after, limit + 1)).fetchall()
        page = rows[:limit]
        return {"records": [dict(json.loads(row["payload"]), server_seq=row["server_seq"]) for row in page],
                "cursor": page[-1]["server_seq"] if page else after, "more": len(rows) > limit}

    # --- Hazards ---
    def upsert_hazard(
        self,
        hazard_id: str,
        lat: float,
        lon: float,
        road: str,
        hazard_type: str = "ROADBLOCK",
        source: str = "DISPATCH",
    ) -> Dict[str, Any]:
        ts = now_iso()
        with self._lock:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO hazards(hazard_id, lat, lon, road, hazard_type, source, active, created_at)
                VALUES (?, ?, ?, ?, ?, ?, 1, ?)
                """,
                (hazard_id, lat, lon, road, hazard_type.upper(), source, ts),
            )
            self._conn.commit()
            row = self._conn.execute("SELECT * FROM hazards WHERE hazard_id = ?", (hazard_id,)).fetchone()
            return dict(row)

    def deactivate_hazard(self, hazard_id: str) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "UPDATE hazards SET active = 0 WHERE hazard_id = ?", (hazard_id,)
            )
            self._conn.commit()
            return cur.rowcount > 0

    def list_hazards(self, active_only: bool = True) -> List[Dict[str, Any]]:
        with self._lock:
            q = "SELECT * FROM hazards WHERE active = 1 ORDER BY created_at DESC" if active_only else "SELECT * FROM hazards ORDER BY created_at DESC"
            return [dict(r) for r in self._conn.execute(q).fetchall()]

    # --- SOS Alerts ---
    def add_sos_alert(
        self,
        trip_id: str,
        lat: float,
        lon: float,
        speed_kmh: float,
        road: str,
    ) -> Dict[str, Any]:
        ts = now_iso()
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT INTO sos_alerts(trip_id, lat, lon, speed_kmh, road, status, created_at)
                VALUES (?, ?, ?, ?, ?, 'ACTIVE', ?)
                """,
                (trip_id, lat, lon, speed_kmh, road, ts),
            )
            self._conn.commit()
            row = self._conn.execute("SELECT * FROM sos_alerts WHERE id = ?", (cur.lastrowid,)).fetchone()
            return dict(row)

    def resolve_sos_alert(self, sos_id: int) -> Optional[Dict[str, Any]]:
        ts = now_iso()
        with self._lock:
            self._conn.execute(
                "UPDATE sos_alerts SET status='RESOLVED', resolved_at=? WHERE id=?",
                (ts, sos_id),
            )
            self._conn.commit()
            row = self._conn.execute("SELECT * FROM sos_alerts WHERE id = ?", (sos_id,)).fetchone()
            return dict(row) if row else None

    def list_sos_alerts(self, limit: int = 30) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM sos_alerts ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(r) for r in rows]

    # --- Telemetry Audit Log ---
    def log_telemetry(self, topic: str, direction: str, payload_str: str) -> Dict[str, Any]:
        ts = now_iso()
        nbytes = len(payload_str.encode("utf-8"))
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT INTO telemetry_events(topic, direction, payload_bytes, payload_json, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (topic, direction, nbytes, payload_str, ts),
            )
            self._conn.commit()
            return {
                "id": cur.lastrowid,
                "topic": topic,
                "direction": direction,
                "payload_bytes": nbytes,
                "payload_json": payload_str,
                "created_at": ts,
            }

    def list_telemetry(self, limit: int = 100) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM telemetry_events ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(r) for r in rows]

    def summary_stats(self) -> Dict[str, Any]:
        with self._lock:
            trips_total = self._conn.execute("SELECT COUNT(*) FROM trips").fetchone()[0]
            trips_paid = self._conn.execute("SELECT COUNT(*) FROM trips WHERE payment_confirmed = 1").fetchone()[0]
            earned_kes = self._conn.execute(
                "SELECT COALESCE(SUM(CASE WHEN final_fare_kes > 0 THEN final_fare_kes ELSE est_fare_kes END), 0.0) FROM trips WHERE payment_confirmed = 1"
            ).fetchone()[0]
            active_sos = self._conn.execute("SELECT COUNT(*) FROM sos_alerts WHERE status = 'ACTIVE'").fetchone()[0]
            active_hazards = self._conn.execute("SELECT COUNT(*) FROM hazards WHERE active = 1").fetchone()[0]
            bytes_in = self._conn.execute(
                "SELECT COALESCE(SUM(payload_bytes), 0) FROM telemetry_events WHERE direction = 'IN'"
            ).fetchone()[0]
            bytes_out = self._conn.execute(
                "SELECT COALESCE(SUM(payload_bytes), 0) FROM telemetry_events WHERE direction = 'OUT'"
            ).fetchone()[0]
            packets_total = self._conn.execute("SELECT COUNT(*) FROM telemetry_events").fetchone()[0]
            return {
                "trips_total": trips_total,
                "trips_paid": trips_paid,
                "earned_kes": round(float(earned_kes), 1),
                "active_sos": active_sos,
                "active_hazards": active_hazards,
                "mqtt_bytes_in": int(bytes_in),
                "mqtt_bytes_out": int(bytes_out),
                "mqtt_packets_total": int(packets_total),
            }
