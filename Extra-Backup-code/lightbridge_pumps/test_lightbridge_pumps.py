import copy
from datetime import datetime
import json
import os
import sys
import tempfile
import types
import unittest
from unittest.mock import MagicMock, patch

_TEST_DIR = os.path.dirname(os.path.abspath(__file__))
if _TEST_DIR not in sys.path:
    sys.path.insert(0, _TEST_DIR)

# Provide lightweight stub modules if optional runtime dependencies (pyads, mysql.connector, paho.mqtt)
# are not installed in the local Python environment.
try:
    import pyads  # noqa: F401
except (ImportError, OSError):
    pyads_stub = types.ModuleType("pyads")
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
    mysql_pkg = types.ModuleType("mysql")
    mysql_conn_mod = types.ModuleType("mysql.connector")

    class _MockMySQLError(Exception):
        pass

    mysql_conn_mod.Error = _MockMySQLError
    mysql_conn_mod.connect = MagicMock()
    mysql_pkg.connector = mysql_conn_mod
    sys.modules["mysql"] = mysql_pkg
    sys.modules["mysql.connector"] = mysql_conn_mod

try:
    import paho.mqtt.client  # noqa: F401
except ImportError:
    paho_pkg = types.ModuleType("paho")
    paho_mqtt_pkg = types.ModuleType("paho.mqtt")
    paho_client_mod = types.ModuleType("paho.mqtt.client")
    paho_client_mod.Client = MagicMock()
    paho_mqtt_pkg.client = paho_client_mod
    paho_pkg.mqtt = paho_mqtt_pkg
    sys.modules["paho"] = paho_pkg
    sys.modules["paho.mqtt"] = paho_mqtt_pkg
    sys.modules["paho.mqtt.client"] = paho_client_mod

_TMP_CFG = tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8")
json.dump(
    {
        "mqtt": {
            "server_url": "broker.example.com",
            "user": "test_user",
            "pass": "test_pass",
            "port": 8883,
        },
        "database": {
            "host": "cloud-rds.example.com",
            "user": "db_user",
            "password": "db_password",
            "database": "lightbridge_db",
        },
    },
    _TMP_CFG,
)
_TMP_CFG.close()
os.environ.setdefault("LIGHTBRIDGE_CONFIG_PATH", _TMP_CFG.name)

import database as db  # noqa: E402
import gvl  # noqa: E402
import main  # noqa: E402
import mqtt_service  # noqa: E402
import plc  # noqa: E402
import web_service as ws  # noqa: E402


class FakeCursor:
    def __init__(self):
        self.executed = []
        self.executemany_calls = []
        self.description = None
        self.rows = []
        self.fetchone_results = []
        self.rowcount = 1
        self.closed = False

    def execute(self, sql, params=None):
        self.executed.append((sql, params))

    def executemany(self, sql, seq):
        self.executemany_calls.append((sql, list(seq)))
        self.rowcount = len(seq)

    def fetchone(self):
        if self.fetchone_results:
            return self.fetchone_results.pop(0)
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return list(self.rows)

    def close(self):
        self.closed = True


class FakeConn:
    def __init__(self):
        self.cursor_obj = FakeCursor()
        self.committed = False
        self.rolled_back = False
        self.closed = False
        self.connected = True

    def cursor(self):
        return self.cursor_obj

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled_back = True

    def close(self):
        self.closed = True
        self.connected = False

    def is_connected(self):
        return self.connected

    def ping(self, reconnect=False, attempts=1, delay=0):
        if not self.connected:
            raise db.Error("disconnected")


class TestLightbridgePumps(unittest.TestCase):
    def setUp(self):
        self._orig_params = copy.deepcopy(gvl.parameter_list)
        gvl.sendMqttData = False
        main.dbWritten = False
        db._cloud_connection = None
        db._local_connection = None

    def tearDown(self):
        gvl.parameter_list = self._orig_params
        db._cloud_connection = None
        db._local_connection = None

    def test_insert_record_and_local_fallback_for_booster_pumps(self):
        booster_payload = {
            "id": "boosterPump1",
            "name": "Booster Pump 1",
            "run_status": True,
            "trip_status": False,
            "actual_status": True,
        }
        cloud_conn = FakeConn()
        with patch.object(db.mysql.connector, "connect", return_value=cloud_conn):
            self.assertTrue(db.insert_record(booster_payload))
        self.assertTrue(cloud_conn.committed)
        self.assertTrue(cloud_conn.cursor_obj.closed)
        self.assertEqual(len(cloud_conn.cursor_obj.executed), 1)
        _, params = cloud_conn.cursor_obj.executed[0]
        self.assertEqual(params[0], "boosterPump1")
        self.assertEqual(params[5], False)  # DP_status defaults to False for booster pumps

        # When cloud connect fails, insert_record must NOT hit UnboundLocalError and must buffer locally
        db._cloud_connection = None
        local_conn = FakeConn()
        with patch.object(
            db.mysql.connector,
            "connect",
            side_effect=[db.Error("1040 too many connections"), db.Error("1040"), db.Error("1040"), local_conn],
        ), patch.object(db.time, "sleep"):
            self.assertFalse(db.insert_record(booster_payload))
        self.assertTrue(local_conn.committed)
        self.assertTrue(local_conn.cursor_obj.closed)
        self.assertIn("local_lightbridge_water_pumps", local_conn.cursor_obj.executed[0][0])

        # When both cloud and local DB fail, local_insert_record must not raise UnboundLocalError
        db._local_connection = None
        with patch.object(db.mysql.connector, "connect", side_effect=db.Error("local down")):
            self.assertFalse(db.local_insert_record(booster_payload))

    def test_batch_insert_and_transfer_cleanup(self):
        items = [
            {
                "item_id": "domesticPump1",
                "item_name": "Domestic Pump 1",
                "parameters": {"RunStatus": True, "TripStatus": False, "DPStatus": True, "ActualStatus": True},
            },
            {
                "item_id": "boosterPump2",
                "item_name": "Booster Pump 2",
                "parameters": {"RunStatus": True, "TripStatus": False, "ActualStatus": True},
            },
        ]
        cloud_conn = FakeConn()
        with patch.object(db, "get_cloud_connection", return_value=cloud_conn):
            self.assertTrue(db.insert_pump_records_batch(items))
        self.assertEqual(len(cloud_conn.cursor_obj.executemany_calls), 1)
        _, batch_rows = cloud_conn.cursor_obj.executemany_calls[0]
        self.assertEqual(len(batch_rows), 2)
        self.assertEqual(batch_rows[1][5], False)

        # Transfer local -> cloud deletes local only after cloud commit, and closes both connections
        local_conn = FakeConn()
        local_conn.cursor_obj.fetchone_results = [("local_lightbridge_water_pumps",), (1,)]
        local_conn.cursor_obj.description = [
            ("id",),
            ("pump_id",),
            ("pump_name",),
            ("run_status",),
            ("trip_status",),
            ("dt",),
            ("DP_status",),
            ("actual_status",),
        ]
        local_conn.cursor_obj.rows = [
            (1, "domesticPump1", "Domestic Pump 1", 1, 0, "2026-12-14 10:00:00", 1, 1)
        ]
        cloud_xfer_conn = FakeConn()

        with patch.object(db.mysql.connector, "connect", side_effect=[local_conn, cloud_xfer_conn]):
            db.transfer_and_delete_data(
                db.local_conn_params, db.cloud_conn_params, db.local_table, db.cloud_table
            )
        self.assertTrue(cloud_xfer_conn.committed)
        self.assertTrue(local_conn.committed)
        self.assertTrue(local_conn.closed)
        self.assertTrue(cloud_xfer_conn.closed)
        self.assertTrue(any("DELETE FROM local_lightbridge_water_pumps" in s for s, _ in local_conn.cursor_obj.executed))

    def test_plc_check_closes_connections_and_checks_all_controllers(self):
        opened_conns = []
        # Cycle 1: controller 1 returns False, controller 2 returns True -> must retry!
        # Cycle 2: both return True -> exits loop!
        responses = iter([False, True, True, True])

        class FakeADS:
            def __init__(self, net_id, port):
                self.net_id = net_id
                self.port = port
                self.closed = False
                opened_conns.append(self)

            def open(self):
                pass

            def read_by_name(self, name, dtype):
                return next(responses)

            def close(self):
                self.closed = True

        with patch.object(plc.pyads, "Connection", side_effect=FakeADS), patch.object(plc.time, "sleep") as sleep_mock:
            plc.check_controller_availability()

        sleep_mock.assert_called_once_with(10)
        self.assertEqual(len(opened_conns), 4)
        self.assertTrue(all(c.closed for c in opened_conns))

    def test_polling_closes_ads_and_does_not_repeat_alert_if_telegram_fails(self):
        opened_conns = []
        cycle_values = [False, True, True]  # baseline -> ON -> still ON
        cycle_idx = {"i": 0}

        class FakeCycleADS:
            def __init__(self, net_id, port):
                self.closed = False
                opened_conns.append(self)

            def open(self):
                pass

            def read_by_name(self, name, dtype):
                if name == "GVL.domesticPump1ActualStatus":
                    return cycle_values[cycle_idx["i"]]
                return False

            def close(self):
                self.closed = True

        with patch.object(main.pyads, "Connection", side_effect=FakeCycleADS), patch.object(
            main, "telegram_send_message"
        ) as tg_mock, patch.object(main.db, "insert_record") as insert_rec_mock, patch.object(
            main.db, "insert_pump_trip_alert"
        ) as insert_alert_mock, patch.object(
            main.mqtt, "publish"
        ):
            tg_mock.send_to_telegram.side_effect = RuntimeError("pump.jpg missing")

            # Cycle 0: baseline False
            cycle_idx["i"] = 0
            main._process_one_cycle(datetime(2026, 12, 14, 10, 5, 0))
            insert_rec_mock.assert_not_called()

            # Cycle 1: transitions False -> True; Telegram fails, yet lastValue & DB MUST still update!
            cycle_idx["i"] = 1
            main._process_one_cycle(datetime(2026, 12, 14, 10, 5, 1))
            self.assertEqual(insert_rec_mock.call_count, 1)
            self.assertEqual(insert_alert_mock.call_count, 1)

            # Cycle 2: remains True -> must NOT re-trigger alert or DB insert!
            cycle_idx["i"] = 2
            main._process_one_cycle(datetime(2026, 12, 14, 10, 5, 2))
            self.assertEqual(insert_rec_mock.call_count, 1)
            self.assertEqual(insert_alert_mock.call_count, 1)

        self.assertEqual(len(opened_conns), 6)  # 2 controllers * 3 cycles
        self.assertTrue(all(c.closed for c in opened_conns))

    def test_hourly_flush_and_repeater_resilience(self):
        class FakeHourlyADS:
            def __init__(self, net_id, port):
                pass

            def open(self):
                pass

            def read_by_name(self, name, dtype):
                return False

            def close(self):
                pass

        with patch.object(main.pyads, "Connection", side_effect=FakeHourlyADS), patch.object(
            main.db, "transfer_and_delete_data"
        ) as xfer_mock, patch.object(main.db, "insert_pump_records_batch") as batch_mock, patch.object(
            main.db, "close_connections"
        ) as close_mock:
            main._process_one_cycle(datetime(2026, 12, 14, 11, 0, 5))
            main._process_one_cycle(datetime(2026, 12, 14, 11, 0, 6))
            xfer_mock.assert_called_once()
            batch_mock.assert_called_once()
            self.assertEqual(len(batch_mock.call_args[0][0]), 12)
            close_mock.assert_called_once()

            main._process_one_cycle(datetime(2026, 12, 14, 11, 1, 0))
            self.assertFalse(main.dbWritten)

        # Repeater survives transient exceptions
        calls = {"n": 0}

        def flaky():
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("transient glitch")
            raise KeyboardInterrupt()

        with patch.object(main, "_process_one_cycle", side_effect=flaky), patch.object(main.time, "sleep"):
            with self.assertRaises(KeyboardInterrupt):
                main.data_retrieval_repeater()
        self.assertEqual(calls["n"], 2)

    def test_mqtt_tls_and_auth_before_connect_and_plain_1883(self):
        call_order = []
        fake_client = MagicMock()
        fake_client.username_pw_set.side_effect = lambda u, p: call_order.append("auth")
        fake_client.tls_set.side_effect = lambda **kw: call_order.append("tls")
        fake_client.connect.side_effect = lambda h, p: call_order.append(("connect", h, p))
        fake_client.loop_start.side_effect = lambda: call_order.append("loop_start")

        orig_details = copy.deepcopy(gvl.mqtt_broker_details)
        orig_tls = mqtt_service._tls_configured
        orig_loop = mqtt_service._loop_started
        try:
            mqtt_service._tls_configured = False
            mqtt_service._loop_started = False
            gvl.mqtt_broker_details = {
                "server_url": "mqtt://broker.example.com:8883/path",
                "user": "u",
                "pass": "p",
                "port": 8883,
            }
            with patch.object(mqtt_service, "mqttc", fake_client):
                mqtt_service.connect()

            self.assertEqual(call_order, ["auth", "tls", ("connect", "broker.example.com", 8883), "loop_start"])

            # Port 1883 must NOT enable TLS automatically
            call_order.clear()
            mqtt_service._tls_configured = False
            mqtt_service._loop_started = False
            gvl.mqtt_broker_details = {"server_url": "broker.example.com", "user": "u", "pass": "p", "port": 1883}
            with patch.object(mqtt_service, "mqttc", fake_client):
                mqtt_service.connect()
            self.assertEqual(call_order, ["auth", ("connect", "broker.example.com", 1883), "loop_start"])
        finally:
            gvl.mqtt_broker_details = orig_details
            mqtt_service._tls_configured = orig_tls
            mqtt_service._loop_started = orig_loop

    def test_send_mail_has_timeout_and_handles_errors(self):
        with patch.object(ws.requests, "post", side_effect=RuntimeError("timeout")):
            self.assertFalse(ws.sendMail("sub", "body", "a@b.com"))

    def test_trip_status_transition_and_controller_isolation(self):
        main._last_valid_data_sendable = None
        trip_values = [False, True, True]
        cycle_idx = {"i": 0}

        class PartialFailADS:
            def __init__(self, net_id, port):
                self.net_id = net_id
                self.closed = False

            def open(self):
                if self.net_id == "192.168.20.60.1.1" and cycle_idx["i"] == 2:
                    raise RuntimeError("controller 1 offline")

            def read_by_name(self, name, dtype):
                if name == "GVL.sprinklerMainPumpTripStatus":
                    return trip_values[cycle_idx["i"]]
                return False

            def close(self):
                self.closed = True

        with patch.object(main.pyads, "Connection", side_effect=PartialFailADS), patch.object(
            main, "telegram_send_message"
        ) as tg_mock, patch.object(main.ws, "sendMail", side_effect=RuntimeError("smtp down")), patch.object(
            main.db, "insert_record"
        ) as insert_rec_mock, patch.object(
            main.db, "insert_pump_trip_alert"
        ) as insert_alert_mock, patch.object(
            main.mqtt, "publish"
        ) as mqtt_pub_mock:
            tg_mock.send_to_telegram.side_effect = RuntimeError("tg fail")

            cycle_idx["i"] = 0
            main._process_one_cycle(datetime(2026, 12, 14, 12, 10, 0))
            insert_rec_mock.assert_not_called()

            # Cycle 1: sprinklerMainPump trips; both sendMail and telegram fail, yet DB and lastValue update once
            cycle_idx["i"] = 1
            main._process_one_cycle(datetime(2026, 12, 14, 12, 10, 1))
            self.assertEqual(insert_rec_mock.call_count, 1)
            self.assertEqual(insert_alert_mock.call_count, 1)
            self.assertTrue(any(c.args[0] == "lightbridgepumps" for c in mqtt_pub_mock.call_args_list))

            # Cycle 2: controller 1 is offline, controller 2 still polls and does NOT re-trigger trip alert
            cycle_idx["i"] = 2
            main._process_one_cycle(datetime(2026, 12, 14, 12, 10, 2))
            self.assertEqual(insert_rec_mock.call_count, 1)
            self.assertEqual(insert_alert_mock.call_count, 1)

    def test_insert_pump_trip_alert_closes_cursor_and_handles_failure(self):
        cloud_conn = FakeConn()
        with patch.object(db, "get_cloud_connection", return_value=cloud_conn):
            self.assertTrue(db.insert_pump_trip_alert("Hydrant Main Pump has started", 1))
        self.assertTrue(cloud_conn.committed)
        self.assertTrue(cloud_conn.cursor_obj.closed)

        with patch.object(db, "get_cloud_connection", return_value=None):
            self.assertFalse(db.insert_pump_trip_alert("Hydrant Main Pump has started", 1))

    def test_plc_ads_mock_and_unavailable_error(self):
        import plc_ads

        fallback = plc_ads._FallbackPyADS()
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("LIGHTBRIDGE_MOCK_PLC", None)
            with self.assertRaises(RuntimeError):
                fallback.Connection("192.168.20.60.1.1", 851)

        with patch.dict(os.environ, {"LIGHTBRIDGE_MOCK_PLC": "1"}):
            conn = fallback.Connection("192.168.20.60.1.1", 851)
            conn.open()
            self.assertTrue(conn.read_by_name("GVL.controller_available", fallback.PLCTYPE_BOOL))
            self.assertFalse(conn.read_by_name("GVL.domesticPump1RunStatus", fallback.PLCTYPE_BOOL))
            conn.close()

    def test_validate_config_rejects_placeholders(self):
        orig_cfg = copy.deepcopy(gvl.config)
        try:
            gvl.config["mqtt"]["server_url"] = "your-mqtt-broker-host"
            with patch.dict(os.environ, {}, clear=False):
                os.environ.pop("LIGHTBRIDGE_MOCK_MQTT", None)
                with self.assertRaises(ValueError):
                    gvl.validate_config()

            with patch.dict(os.environ, {"LIGHTBRIDGE_MOCK_PLC": "1", "LIGHTBRIDGE_MOCK_MQTT": "1"}):
                gvl.validate_config()
                mqtt_service.connect()
                mqtt_service.publish("lightbridgepumps", "{}")
                mqtt_service.disconnect()

            with patch.object(gvl, "_resolve_config_path", return_value=None):
                with patch.dict(os.environ, {}, clear=False):
                    os.environ.pop("LIGHTBRIDGE_MOCK_PLC", None)
                    os.environ.pop("LIGHTBRIDGE_MOCK_MQTT", None)
                    with self.assertRaises(FileNotFoundError):
                        gvl._load_config()

                with patch.dict(os.environ, {"LIGHTBRIDGE_MOCK_PLC": "1", "LIGHTBRIDGE_MOCK_MQTT": "1"}):
                    path, loaded = gvl._load_config()
                    self.assertIsNone(path)
                    self.assertIn("mqtt", loaded)
                    self.assertIn("database", loaded)
        finally:
            gvl.config = orig_cfg


def tearDownModule():
    try:
        os.unlink(_TMP_CFG.name)
    except OSError:
        pass


if __name__ == "__main__":
    unittest.main()
