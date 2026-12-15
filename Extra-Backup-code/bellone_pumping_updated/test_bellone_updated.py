import copy
import json
import os
import sys
import tempfile
import types
import unittest
from datetime import datetime
from typing import Any
from unittest.mock import MagicMock, patch

# Import real runtime packages when available; fall back to stubs only if unavailable
# (e.g., pyads raises FileNotFoundError on Windows without Beckhoff TcAdsDll.dll).
try:
    import pyads  # noqa: F401
except (ImportError, OSError):
    pyads_stub: Any = types.ModuleType("pyads")
    pyads_stub.PLCTYPE_BOOL = "BOOL"
    pyads_stub.PLCTYPE_INT = "INT"
    pyads_stub.PLCTYPE_DINT = "DINT"
    pyads_stub.PLCTYPE_REAL = "REAL"
    pyads_stub.ADSError = Exception
    pyads_stub.Connection = MagicMock()
    sys.modules["pyads"] = pyads_stub

try:
    import mysql.connector  # noqa: F401
except ImportError:
    mysql_pkg: Any = types.ModuleType("mysql")
    mysql_conn_mod: Any = types.ModuleType("mysql.connector")

    class _MockMySQLError(Exception):
        def __init__(self, msg="", errno=None):
            super().__init__(msg)
            self.errno = errno

    mysql_conn_mod.Error = _MockMySQLError
    mysql_conn_mod.connect = MagicMock()
    mysql_pkg.connector = mysql_conn_mod
    sys.modules["mysql"] = mysql_pkg
    sys.modules["mysql.connector"] = mysql_conn_mod

try:
    import paho.mqtt.client  # noqa: F401
except ImportError:
    paho_pkg: Any = types.ModuleType("paho")
    paho_mqtt_pkg: Any = types.ModuleType("paho.mqtt")
    paho_client_mod: Any = types.ModuleType("paho.mqtt.client")

    class _MockCallbackVersion:
        VERSION1 = 1

    paho_client_mod.CallbackAPIVersion = _MockCallbackVersion
    paho_client_mod.Client = MagicMock(return_value=MagicMock())
    paho_mqtt_pkg.client = paho_client_mod
    paho_pkg.mqtt = paho_mqtt_pkg
    sys.modules["paho"] = paho_pkg
    sys.modules["paho.mqtt"] = paho_mqtt_pkg
    sys.modules["paho.mqtt.client"] = paho_client_mod

# Point BELLONE_CONFIG_PATH to a temporary config file for isolated unit testing
_tmp_cfg = tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8")
json.dump(
    {
        "mqtt": {
            "server_url": "localhost",
            "user": "bellona_user",
            "pass": "secret",
            "port": 1883,
        },
        "database": {
            "host": "cloud-host",
            "user": "cloud_user",
            "password": "cloud_password",
            "database": "bellona_db",
        },
        "local_database": {
            "host": "localhost",
            "user": "root",
            "password": "root",
            "database": "local_bellona_db",
        },
    },
    _tmp_cfg,
)
_tmp_cfg.close()
os.environ["BELLONE_CONFIG_PATH"] = _tmp_cfg.name

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import gvl  # noqa: E402
import database as db  # noqa: E402
import mqtt_service  # noqa: E402
import plc  # noqa: E402
import web_service as ws  # noqa: E402
import main  # noqa: E402


class FakeCursor:
    def __init__(self, rows=None, tables=True):
        self.executed = []
        self.many_executed = []
        self._rows = rows or []
        self._tables = tables
        self.rowcount = 0
        self.lastrowid = 42
        self.description = [
            ("id",),
            ("pump_id",),
            ("pump_name",),
            ("run_status",),
            ("trip_status",),
            ("dt",),
            ("DP_status",),
            ("actual_status",),
        ]

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if "SELECT COUNT(*)" in sql:
            self._next_fetchone = (len(self._rows),)
        elif "SHOW TABLES" in sql:
            self._next_fetchone = ("local_bellona_DieselPump_storage",) if self._tables else None

    def executemany(self, sql, seq):
        items = list(seq)
        self.many_executed.append((sql, items))
        self.rowcount = len(items)

    def fetchone(self):
        return getattr(self, "_next_fetchone", None)

    def fetchall(self):
        return self._rows

    def close(self):
        pass


class FakeConn:
    def __init__(self, rows=None):
        self.cursor_obj = FakeCursor(rows=rows)
        self.committed = False
        self.rolled_back = False
        self.closed = False
        self._connected = True

    def is_connected(self):
        return self._connected and not self.closed

    def ping(self, reconnect=True, attempts=1, delay=0):
        return None

    def cursor(self):
        return self.cursor_obj

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled_back = True

    def close(self):
        self.closed = True
        self._connected = False


class TestBelloneUpdated(unittest.TestCase):
    def setUp(self):
        db.close_connections()
        gvl.sendMqttData = True
        gvl.data_sendable_from_gvl["data"]["items"] = []
        main.dbWritten = False
        main.connection_lost_mailsend = False
        main.error_tracking.clear()

    def test_bellone_topics_and_tables(self):
        self.assertEqual(gvl.parameter_list[0]["mqtt_topic"], "bellonapumps")
        self.assertEqual(gvl.parameter_list[0]["table"], "bellona_water_pumps")
        self.assertEqual(mqtt_service.ASK_TOPIC, "bellonapumps-ask")
        self.assertEqual(db.cloud_table, "bellona_water_pumps")
        self.assertEqual(db.alerts_table, "bellona_alerts")
        self.assertEqual(db.blu_ticket_table, "bellona_blu_app_ticket_record")
        self.assertEqual(db.cloud_diesel_table, "bellona_DieselPump_storage")
        self.assertEqual(db.cloud_conn_params["database"], "bellona_db")
        self.assertFalse(hasattr(db, "local_conn_params"))
        self.assertFalse(hasattr(db, "get_local_connection"))

    def test_batch_cloud_insert_no_auto_column_and_splits_diesel(self):
        cloud_conn = FakeConn()
        with patch.object(db, "get_cloud_connection", return_value=cloud_conn):
            pump_items = [
                {
                    "item_id": "domesticPump1",
                    "item_name": "Domestic Pump 1",
                    "parameters": {
                        "RunStatus": True,
                        "TripStatus": False,
                        "DPStatus": True,
                        "ActualStatus": True,
                    },
                },
                {
                    "item_id": "dieselPumpFuel",
                    "item_name": "Diesel Pump Fuel Level",
                    "parameters": {"fuelLevel": 78.456},
                },
            ]
            db.insert_pump_records_batch(pump_items)

        self.assertTrue(cloud_conn.committed)
        # Water pump insert uses 7 columns without 'auto' and excludes dieselPumpFuel
        sql_pump, rows = cloud_conn.cursor_obj.many_executed[0]
        self.assertIn("INSERT INTO bellona_water_pumps", sql_pump)
        self.assertNotIn("auto", sql_pump)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][0], "domesticPump1")
        self.assertEqual(len(rows[0]), 7)

        # Diesel fuel inserted into bellona_DieselPump_storage
        diesel_sql, diesel_vals = cloud_conn.cursor_obj.executed[0]
        self.assertIn("INSERT INTO bellona_DieselPump_storage", diesel_sql)
        self.assertEqual(diesel_vals[0], 78.46)

    def test_cloud_only_when_cloud_connection_fails_no_local_fallback(self):
        with patch.object(db, "get_cloud_connection", return_value=None):
            pump_items = [
                {
                    "item_id": "flushingPump1",
                    "item_name": "Flushing Pump 1",
                    "parameters": {
                        "RunStatus": False,
                        "TripStatus": True,
                        "DPStatus": False,
                        "ActualStatus": False,
                    },
                },
                {
                    "item_id": "dieselPumpFuel",
                    "item_name": "Diesel Pump Fuel Level",
                    "parameters": {"fuelLevel": 42.1},
                },
            ]
            # Should not crash when cloud is unreachable and local DB is commented out
            db.insert_pump_records_batch(pump_items)
        self.assertFalse(hasattr(db, "insert_pump_batch_to_local"))
        self.assertFalse(hasattr(db, "transfer_and_delete_data"))
        self.assertFalse(hasattr(db, "transfer_diesel_data"))

    def test_mqtt_connect_orders_auth_and_tls_before_connect(self):
        call_order = []
        mock_client = MagicMock()
        mock_client.username_pw_set.side_effect = lambda *a: call_order.append("auth")
        mock_client.tls_set.side_effect = lambda **kw: call_order.append("tls")
        mock_client.connect.side_effect = lambda *a: call_order.append("connect")
        mock_client.loop_start.side_effect = lambda: call_order.append("loop_start")

        old_tls = mqtt_service._tls_configured
        old_loop = mqtt_service._loop_started
        old_broker = dict(gvl.mqtt_broker_details)
        try:
            mqtt_service._tls_configured = False
            mqtt_service._loop_started = False
            gvl.mqtt_broker_details = {
                "server_url": "broker.example.com",
                "user": "u",
                "pass": "p",
                "port": 8883,
            }
            with patch.object(mqtt_service, "mqttc", mock_client):
                mqtt_service.connect()
            self.assertEqual(call_order, ["auth", "tls", "connect", "loop_start"])
        finally:
            mqtt_service._tls_configured = old_tls
            mqtt_service._loop_started = old_loop
            gvl.mqtt_broker_details = old_broker

    def test_flushing_trip_case_insensitive_blu_app_and_dcb_no_crash(self):
        with patch.object(ws, "sendBluAlertforFlushing", return_value={"data": {"id": "SR-99"}}) as flush_mock, patch.object(
            ws, "sendMail"
        ) as mail_mock, patch.object(db, "insert_pump_trip_alert", return_value=1), patch.object(
            mqtt_service, "publish"
        ) as mqtt_pub:
            param = {"PLCVariableName": "flushingPump1TripStatus", "lastValue": False}
            item = {"id": "flushingPump1", "name": "Flushing Pump 1"}
            changed = main._handle_trip_status(item, param, True, "Sat, 12 December 2026", "10:00 PM")
            self.assertTrue(changed)
            flush_mock.assert_called_once()
            mail_mock.assert_called_once()
            mqtt_pub.assert_called_with("bellona_alerts", "new-alert-notification")

            # Non-domestic/non-flush pump (Dcb Pump) must not raise UnboundLocalError
            dcb_param = {"PLCVariableName": "DcbPumpTripStatus", "lastValue": False}
            dcb_item = {"id": "DcbPump", "name": "Dcb Pump"}
            changed_dcb = main._handle_trip_status(dcb_item, dcb_param, True, "Sat, 12 December 2026", "10:00 PM")
            self.assertTrue(changed_dcb)

    def test_fire_pump_actual_status_email_dedup_and_bellone_mqtt_shape(self):
        # Fire pump ON sends email once; repeated transition without OFF doesn't duplicate
        param = {"PLCVariableName": "hydrantMainPumpActualStatus", "lastValue": False}
        item = {"id": "hydrantMainPump", "name": "Hydrant Main Pump"}
        with patch.object(ws, "sendMail") as mail_mock:
            changed1 = main._handle_actual_status(item, param, True, "Sat, 12 December 2026", None, None)
            self.assertTrue(changed1)
            self.assertEqual(mail_mock.call_count, 1)
            self.assertIn("Bellona Fire Pump Alert", mail_mock.call_args[0][0])

            # Simulate staying ON -> no new email
            changed2 = main._handle_actual_status(item, param, True, "Sat, 12 December 2026", None, None)
            self.assertFalse(changed2)
            self.assertEqual(mail_mock.call_count, 1)

        # Bellone MQTT payload caching keeps {"device_type": "pumps", "data": {"device_type": "pumps", "items": [...]}}
        main._update_mqtt_cache({"item_id": "domesticPump1", "item_name": "Domestic Pump 1", "parameters": {"RunStatus": True}})
        main._update_mqtt_cache({"item_id": "domesticPump1", "item_name": "Domestic Pump 1", "parameters": {"RunStatus": False}})
        items = gvl.data_sendable_from_gvl["data"]["items"]
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["parameters"]["RunStatus"], False)

    def test_process_one_cycle_10min_batch_and_mqtt_publish(self):
        # Mock PLC reads for all Bellone controllers
        def fake_read(var_name, dtype):
            if "fuelLevel" in var_name:
                return 65.5
            if dtype == "INT" or dtype == "DINT":
                return 80
            return False

        fake_plc = MagicMock()
        fake_plc.read_by_name.side_effect = fake_read

        # Deepcopy parameter_list so test doesn't mutate module state permanently
        orig_params = gvl.parameter_list
        gvl.parameter_list = copy.deepcopy(orig_params)
        try:
            with patch("pyads.Connection", return_value=fake_plc), patch.object(
                db, "insert_pump_records_batch"
            ) as batch_mock, patch.object(db, "close_connections") as close_mock, patch.object(
                mqtt_service, "publish"
            ) as mqtt_pub:
                main._process_one_cycle(datetime(2026, 12, 12, 10, 20, 0))

            batch_mock.assert_called_once()
            all_pumps_arg, diesel_arg = batch_mock.call_args[0]
            self.assertTrue(all(p["item_id"] != "dieselPumpFuel" for p in all_pumps_arg))
            self.assertEqual(diesel_arg["item_id"], "dieselPumpFuel")
            close_mock.assert_called_once()

            mqtt_pub.assert_called_once()
            topic_arg, payload_arg = mqtt_pub.call_args[0]
            self.assertEqual(topic_arg, "bellonapumps")
            decoded = json.loads(payload_arg)
            self.assertEqual(decoded["device_type"], "pumps")
            self.assertIn("items", decoded["data"])
            self.assertGreater(len(decoded["data"]["items"]), 0)
        finally:
            gvl.parameter_list = orig_params

    def test_alerts_blu_ticket_diesel_transfer_and_tank_errors(self):
        cloud_conn = FakeConn()
        with patch.object(db, "connect_with_retry", return_value=cloud_conn):
            alert_id = db.insert_pump_trip_alert("Domestic Pump 1 has tripped", 1)
            self.assertEqual(alert_id, 42)
            ok = db.insert_blu_ticket_record(alert_id, "SR-100")
            self.assertTrue(ok)
        self.assertIn("INSERT INTO bellona_alerts", cloud_conn.cursor_obj.executed[0][0])
        self.assertIn("INSERT INTO bellona_blu_app_ticket_record", cloud_conn.cursor_obj.executed[1][0])

        # Tank data_error and communication_error transitions do not raise NameError
        with patch.object(db, "insert_pump_trip_alert", return_value=1), patch.object(
            mqtt_service, "publish"
        ), patch.object(ws, "sendMail") as mail_mock:
            err_param = {"PLCVariableName": "overheadDomesticTankDataError", "lastValue": False}
            err_item = {"id": "domesticPump1", "name": "Domestic Pump 1"}
            main._handle_tank_error_param(err_item, err_param, True, "data_error", "Sat, 12 December 2026", "10:00 PM")
            mail_mock.assert_called_once()

        # PLC availability check closes every controller connection
        fake_conn = MagicMock()
        fake_conn.read_by_name.return_value = True
        with patch("pyads.Connection", return_value=fake_conn):
            plc.check_controller_availability()
        self.assertEqual(fake_conn.open.call_count, len(gvl.parameter_list[0]["controllers"]))
        self.assertEqual(fake_conn.close.call_count, len(gvl.parameter_list[0]["controllers"]))

    def test_plc_ads_fallback_mock_and_error(self):
        import plc_ads

        fallback = plc_ads._FallbackPyADS()
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("BELLONE_MOCK_PLC", None)
            with self.assertRaises(RuntimeError):
                fallback.Connection("5.103.234.244.1.1", 851)

        with patch.dict(os.environ, {"BELLONE_MOCK_PLC": "1"}):
            conn = fallback.Connection("5.103.234.244.1.1", 851)
            conn.open()
            self.assertTrue(conn.read_by_name("GVL.controller_available", fallback.PLCTYPE_BOOL))
            self.assertEqual(conn.read_by_name("GVL.fuelLevel", fallback.PLCTYPE_REAL), 50.0)
            self.assertEqual(conn.read_by_name("GVL.tank", fallback.PLCTYPE_INT), 50)
            self.assertFalse(conn.read_by_name("GVL.pumpRun", fallback.PLCTYPE_BOOL))
            conn.close()

    def test_cloud_hardening_config_mqtt_db_and_repeater(self):
        # 1. MQTT host normalization strips URI schemes and paths
        self.assertEqual(mqtt_service._normalize_broker_host("mqtt://broker.example.com:8883/ws"), "broker.example.com")
        self.assertEqual(mqtt_service._normalize_broker_host("broker.example.com"), "broker.example.com")

        # 2. Placeholder detection and env var overrides
        orig_cfg = copy.deepcopy(gvl.config)
        try:
            gvl.config["database"]["host"] = "your-rds-host"
            with self.assertRaises(ValueError):
                gvl.validate_config()

            with patch.dict(
                os.environ,
                {
                    "BELLONE_DB_HOST": "prod-rds.example.com",
                    "BELLONE_MQTT_SERVER_URL": "mqtt.example.com",
                    "BELLONE_DISABLE_LOCAL_DB": "1",
                },
            ):
                overridden = gvl._apply_env_overrides(orig_cfg)
                self.assertEqual(overridden["database"]["host"], "prod-rds.example.com")
                self.assertEqual(overridden["mqtt"]["server_url"], "mqtt.example.com")
                self.assertFalse(overridden["local_database"]["enabled"])
        finally:
            gvl.config = orig_cfg

        # 3. ensure_cloud_tables runs idempotent CREATE TABLE IF NOT EXISTS statements
        cloud_conn = FakeConn()
        with patch.object(db, "get_cloud_connection", return_value=cloud_conn):
            self.assertTrue(db.ensure_cloud_tables())
        self.assertTrue(cloud_conn.committed)
        self.assertEqual(len(cloud_conn.cursor_obj.executed), 4)
        self.assertTrue(all("CREATE TABLE IF NOT EXISTS" in sql for sql, _ in cloud_conn.cursor_obj.executed))

        # 4. Partial cloud pump failure does not crash when local DB is commented out
        partial_conn = FakeConn()
        partial_conn.cursor_obj.executemany = MagicMock(side_effect=Exception("batch fail"))

        def fail_pump_succeed_diesel(sql, params=None):
            if "bellona_water_pumps" in sql:
                raise Exception("pump insert fail")
            partial_conn.cursor_obj.executed.append((sql, params))

        partial_conn.cursor_obj.execute = fail_pump_succeed_diesel
        with patch.object(db, "get_cloud_connection", return_value=partial_conn):
            pump_items = [
                {
                    "item_id": "domesticPump1",
                    "item_name": "Domestic Pump 1",
                    "parameters": {"RunStatus": True, "TripStatus": False, "DPStatus": True, "ActualStatus": True},
                },
                {
                    "item_id": "dieselPumpFuel",
                    "item_name": "Diesel Pump Fuel Level",
                    "parameters": {"fuelLevel": 60.0},
                },
            ]
            db.insert_pump_records_batch(pump_items)
        self.assertTrue(
            any("INSERT INTO bellona_DieselPump_storage" in sql for sql, _ in partial_conn.cursor_obj.executed)
        )

        # 5. data_retrieval_repeater survives transient exceptions in _process_one_cycle
        calls = {"n": 0}

        def flaky_cycle():
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("transient error")
            raise KeyboardInterrupt()

        with patch.object(main, "_process_one_cycle", side_effect=flaky_cycle), patch("time.sleep"):
            with self.assertRaises(KeyboardInterrupt):
                main.data_retrieval_repeater()
        self.assertEqual(calls["n"], 2)

        # 6. Startup PLC gate can be bypassed with BELLONE_SKIP_STARTUP_PLC_CHECK=1
        with patch.dict(os.environ, {"BELLONE_SKIP_STARTUP_PLC_CHECK": "1"}):
            plc.check_controller_availability()

        # 7. Graceful shutdown closes cloud DB without network ping and stops MQTT loop cleanly
        cached_cloud = FakeConn()
        cached_cloud.is_connected = MagicMock(side_effect=AssertionError("should not ping on close"))
        db._cloud_connection = cached_cloud
        db.close_connections()
        self.assertTrue(cached_cloud.closed)
        self.assertIsNone(db._cloud_connection)

        old_loop = mqtt_service._loop_started
        try:
            mqtt_service._loop_started = True
            mock_mqtt = MagicMock()
            with patch.object(mqtt_service, "mqttc", mock_mqtt):
                mqtt_service.disconnect()
            mock_mqtt.loop_stop.assert_called_once()
            mock_mqtt.disconnect.assert_called_once()
            self.assertFalse(mqtt_service._loop_started)
        finally:
            mqtt_service._loop_started = old_loop

    def test_cloud_plc_route_config_and_connection(self):
        import plc_ads

        orig_cfg = copy.deepcopy(gvl.config)
        try:
            with patch.dict(
                os.environ,
                {
                    "BELLONE_PLC_PORT": "852",
                    "BELLONE_PLC_SENDER_NET_ID": "10.0.0.10.1.1",
                    "BELLONE_PLC_ROUTE_USER": "Admin",
                    "BELLONE_PLC_ROUTE_PASSWORD": "pw",
                    "BELLONE_PLC_ROUTES_JSON": '{"5.103.234.244.1.1": "10.20.30.40"}',
                    "BELLONE_PLC_DEFAULT_IP": "10.20.30.99",
                },
            ):
                overridden = gvl._apply_env_overrides(orig_cfg)

            self.assertEqual(overridden["plc"]["port"], 852)
            self.assertEqual(overridden["plc"]["sender_ams_net_id"], "10.0.0.10.1.1")
            self.assertEqual(overridden["plc"]["routes"]["5.103.234.244.1.1"], "10.20.30.40")

            gvl.config = overridden
            with patch("pyads.Connection") as conn_mock:
                plc.create_connection("5.103.234.244.1.1", 851)
                conn_mock.assert_called_with("5.103.234.244.1.1", 851, ip_address="10.20.30.40")

                plc.create_connection("5.132.94.203.1.1", 851)
                conn_mock.assert_called_with("5.132.94.203.1.1", 851, ip_address="10.20.30.99")

            with patch.object(plc, "PYADS_AVAILABLE", True), patch.object(
                plc_ads.pyads, "open_port", create=True
            ) as open_port_mock, patch.object(
                plc_ads.pyads, "set_local_address", create=True
            ) as set_local_mock, patch.object(
                plc_ads.pyads, "add_route_to_plc", create=True
            ) as add_route_mock:
                os.environ.pop("BELLONE_MOCK_PLC", None)
                plc.configure_cloud_ads_routes()
                open_port_mock.assert_called_once()
                set_local_mock.assert_called_once_with("10.0.0.10.1.1")
                add_route_mock.assert_called_once()
                self.assertEqual(add_route_mock.call_args[0][0], "10.0.0.10.1.1")
                self.assertEqual(add_route_mock.call_args[0][2], "10.20.30.40")
        finally:
            gvl.config = orig_cfg

        # Default config.json disables local_database and defines all 4 PLC Net ID route slots
        repo_cfg_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "config.json")
        with open(repo_cfg_path, "r", encoding="utf-8") as f:
            repo_cfg = json.load(f)
        self.assertFalse(repo_cfg["local_database"]["enabled"])
        self.assertEqual(
            set(repo_cfg["plc"]["routes"].keys()),
            {"5.103.234.244.1.1", "5.132.94.203.1.1", "5.140.131.40.1.1", "5.103.234.128.1.1"},
        )

    def test_db_overload_timeout_cooldown_and_cycle_resilience(self):
        import threading
        import time

        # 1. Hung DB call times out cleanly, triggers cooldown, and does not block caller
        release_event = threading.Event()

        def hung_execute(*_args, **_kwargs):
            release_event.wait(timeout=2.0)

        hung_conn = FakeConn()
        hung_conn.cursor_obj.executemany = hung_execute

        old_timeout = db._DB_OPERATION_TIMEOUT
        old_retry_after = db._db_retry_after
        old_supported = db._socket_timeouts_supported
        try:
            db._DB_OPERATION_TIMEOUT = 0.05
            db._db_retry_after = 0.0
            with patch.object(db, "get_cloud_connection", return_value=hung_conn):
                start = time.monotonic()
                db.insert_pump_records_batch(
                    [
                        {
                            "item_id": "domesticPump1",
                            "item_name": "Domestic Pump 1",
                            "parameters": {"RunStatus": True, "TripStatus": False, "DPStatus": True, "ActualStatus": True},
                        }
                    ]
                )
                elapsed = time.monotonic() - start
            self.assertLess(elapsed, 0.5)
            self.assertGreater(db._db_retry_after, time.monotonic())
        finally:
            release_event.set()
            time.sleep(0.05)
            db._DB_OPERATION_TIMEOUT = old_timeout
            db._db_retry_after = old_retry_after

        # 2. Unsupported read/write_timeout fallback still applies raw socket timeout
        raw_sock = MagicMock()
        fake_mysql_conn = MagicMock()
        fake_mysql_conn._socket = MagicMock(sock=raw_sock)
        call_kwargs = []

        def mock_connect(**kwargs):
            call_kwargs.append(kwargs)
            if "read_timeout" in kwargs:
                raise AttributeError("Unsupported argument 'read_timeout'")
            return fake_mysql_conn

        try:
            db._socket_timeouts_supported = True
            with patch.object(db.mysql.connector, "connect", side_effect=mock_connect):
                conn = db._connect_once({"host": "h", "read_timeout": 15, "write_timeout": 15})
            self.assertIs(conn, fake_mysql_conn)
            self.assertFalse(db._socket_timeouts_supported)
            raw_sock.settimeout.assert_called_once_with(15.0)
        finally:
            db._socket_timeouts_supported = old_supported

        # 3. Dead connection after batch failure skips individual row loop instead of hammering dead DB
        dead_conn = FakeConn()
        dead_conn.cursor_obj.executemany = MagicMock(side_effect=Exception("2013 Lost connection"))
        dead_conn.cursor_obj.execute = MagicMock()
        dead_conn._connected = False
        with patch.object(db, "get_cloud_connection", side_effect=[dead_conn, None]):
            ok = db.insert_pump_batch_to_cloud(
                [
                    {
                        "item_id": "domesticPump1",
                        "item_name": "Domestic Pump 1",
                        "parameters": {"RunStatus": True, "TripStatus": False, "DPStatus": True, "ActualStatus": True},
                    }
                ]
            )
        self.assertFalse(ok)
        dead_conn.cursor_obj.execute.assert_not_called()

        # 4. _process_one_cycle continues, marks dbWritten=True, and publishes MQTT even when DB raises
        def fake_read(var_name, dtype):
            if "fuelLevel" in var_name:
                return 55.0
            if dtype in ("INT", "DINT"):
                return 70
            return False

        fake_plc = MagicMock()
        fake_plc.read_by_name.side_effect = fake_read
        orig_params = gvl.parameter_list
        gvl.parameter_list = copy.deepcopy(orig_params)
        try:
            with patch("pyads.Connection", return_value=fake_plc), patch.object(
                db, "insert_pump_records_batch", side_effect=RuntimeError("DB overloaded")
            ), patch.object(db, "close_connections", side_effect=RuntimeError("close failed")), patch.object(
                mqtt_service, "publish"
            ) as mqtt_pub:
                main._process_one_cycle(datetime(2026, 12, 12, 10, 20, 0))
            self.assertTrue(main.dbWritten)
            mqtt_pub.assert_called_once()
        finally:
            gvl.parameter_list = orig_params


def tearDownModule():
    try:
        os.remove(_tmp_cfg.name)
    except OSError:
        pass


if __name__ == "__main__":
    unittest.main()
