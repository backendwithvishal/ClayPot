from contextlib import suppress
from datetime import datetime
import importlib
import json
import os
import sys
import time
import traceback

import database as db
import gvl
import mqtt_service as mqtt
import plc
from plc_ads import pyads
import web_service as ws

_TELEGRAM_DIR = os.path.join(os.path.dirname(__file__), "..", "telegram")
if os.path.isdir(_TELEGRAM_DIR) and _TELEGRAM_DIR not in sys.path:
    sys.path.insert(0, _TELEGRAM_DIR)

try:
    telegram_send_message = importlib.import_module("telegram_send_message")
    print("✅ Telegram module loaded")
except ModuleNotFoundError as e:
    if e.name == "telegram_send_message":
        print("ℹ️ Optional 'telegram_send_message' module not found; Telegram alerts disabled.")
    else:
        print(f"⚠️ Telegram module dependency missing ({e}); Telegram alerts disabled.")
    telegram_send_message = None
except Exception as e:
    print(f"⚠️ Failed to initialize Telegram module ({e}); Telegram alerts disabled.")
    telegram_send_message = None


LIGHTBRIDGE_TELEGRAM_CHAT_ID = "-1002367114961"
LIGHTBRIDGE_ALERT_TOPIC = "lightbridge_alerts"
LIGHTBRIDGE_TRIP_RECIPIENTS = (
    "octopus.qa.lightbridge@gmail.com,"
    "lightbridge.fms@houseofhiranandani.co.in,"
    "lightbridge.pm@houseofhiranandani.co.in"
)
FIRE_PUMP_NAMES = {
    "Hydrant Main Pump",
    "Sprinkler Main Pump",
    "Booster Pump 1",
    "Booster Pump 2",
    "Diesel Pump",
}

web_send_counter = 300
web_send_threshold = 300
dbWritten = False
previous_tripstatus = None
_last_valid_data_sendable = None


def _build_trip_email_html(dynamic_content):
    """Build Lightbridge pump trip HTML email body."""
    return (
        "<html><body>"
        "<table id='octopus-table' border='1' bordercolor='#fff' cellspacing='0' cellpadding='15' style='border-radius:15px'>"
        "<tr style='background-color:black;color:#fff' class='tableheader'>"
        "<th colspan='3'>Pump  trip alert</th>"
        "</tr>"
        f"<tr><td style='background-color:orange;color:#fff'><b>{dynamic_content}</b></td></tr>"
        "</table>"
        "<br/><br/><img id='kidsImg' style='width:300px;height:auto;align:center;' src='https://www.octopus-automation.com/apps/eqi/images/kids.png'/>"
        "&nbsp; &nbsp; <img id='logoImg' src='https://www.octopus-automation.com/apps/eqi/images/octopus-logo-dark-hoh.png' style='width:150px;height:auto;align:center;'/>"
        "<h5>'CLEANER ENVIRONMENT FOR FUTURE GENERATIONS'</h5>"
        "<span class='smallText lighText' style='font-size:.9em;color:grey;'>This is an automated email from the Octopus system. Please do not reply to this email.</span>"
        "</body></html>"
    )


def _send_telegram_safe(message, image_path="pump.jpg", chat_id=LIGHTBRIDGE_TELEGRAM_CHAT_ID):
    """Send Telegram notification without allowing transport/file errors to break polling."""
    if telegram_send_message is None:
        return
    try:
        telegram_send_message.send_to_telegram(message, image_path, chat_id)
    except Exception as exc:
        print(f"Error sending telegram message: {exc}")


def _safe_publish_mqtt(topic, payload):
    """Publish MQTT notification safely without aborting the cycle."""
    try:
        mqtt.publish(topic, payload)
    except Exception as exc:
        print(f"Error publishing MQTT to {topic}: {exc}")


def _safe_insert_alert(msg, level):
    """Insert alert record safely without aborting status tracking."""
    try:
        db.insert_pump_trip_alert(msg, level)
    except Exception as exc:
        print(f"Error inserting alert record: {exc}")


def _handle_trip_status_change(item, param, x, formatted_time, formatted_hr_min):
    """Detect trip_status transitions, update lastValue immediately, and send notifications."""
    prev_value = param.get("lastValue")
    param["lastValue"] = x
    if prev_value is None or x == prev_value:
        return False

    print("inside lastvalue if")
    gvl.sendMqttData = True

    if x:
        subject = "Lightbridge pump trip alert"
        r_status = "has tripped"
        r_status_body = f" has tripped @ {formatted_hr_min}"
        print("rStatsus--", r_status)
        _safe_insert_alert(f"{item['name']} has tripped", 1)
    else:
        subject = "Lightbridge pump trip reverted"
        r_status = "Trip status reverted."
        r_status_body = f" which had tripped before has been reverted to normal status @ {formatted_hr_min} "
        _safe_insert_alert(f"{item['name']} trip status has been reset", 3)

    _safe_publish_mqtt(LIGHTBRIDGE_ALERT_TOPIC, "new-alert-notification")
    print("rStatsus", r_status)

    dynamic_content = f"{item['name']} {r_status_body} on {formatted_time}"
    print("dynamic-=->", dynamic_content)
    email_body = _build_trip_email_html(dynamic_content)

    try:
        ws.sendMail(subject, email_body, LIGHTBRIDGE_TRIP_RECIPIENTS)
        print("sending mail")
    except Exception as exc:
        print(f"Error sending trip email: {exc}")

    telegram_message = (
        f"{dynamic_content}"
        f"\n\n<i>* This is an automated AI message by Octopus @ {formatted_time} *</i>"
    )
    _send_telegram_safe(telegram_message)
    return True


def _handle_actual_status_change(item, param, x, formatted_time):
    """Detect actual_status transitions, update lastValue immediately, and notify Telegram."""
    prev_value = param.get("lastValue")
    param["lastValue"] = x
    if prev_value is None or x == prev_value:
        return False

    gvl.sendMqttData = True
    print("inside lastvalue if")
    r_status = " switched ON" if x else " switched OFF"
    telegram_message = (
        f"{item['name']} {r_status}"
        f"\n\n<i>* This is an automated AI message by Octopus @ {formatted_time} *</i>"
    )
    _send_telegram_safe(telegram_message)
    print("item id==>,", item["id"])
    print("paramet==>",)
    return True


def _process_one_cycle(current_time=None):
    """Execute one PLC poll, alert evaluation, hourly DB flush, and MQTT publish cycle."""
    global dbWritten, _last_valid_data_sendable

    dt = current_time or datetime.now()
    formatted_time = dt.strftime("%a, %d %B %Y")
    formatted_hr_min = dt.strftime("%I:%M %p")
    complete_database_set = []

    for device_type in gvl.parameter_list:
        mqtt_obj = {"device_type": device_type["device_type"], "items": []}
        data_sendable = {"device_type": device_type["device_type"], "data": mqtt_obj}
        complete_database_data = []

        for controller in device_type["controllers"]:
            plc_obj = None
            try:
                plc_obj = pyads.Connection(controller["controller_net_id"], gvl.controller_port)
                plc_obj.open()

                for item in controller["items"]:
                    has_pump_trip_changed = False
                    has_pump_run_changed = False
                    mqtt_item_data = {"item_id": item["id"], "item_name": item["name"], "parameters": {}}
                    item_table_data = {"id": item["id"], "name": item["name"]}

                    for param in item["parameters"]:
                        try:
                            x = plc_obj.read_by_name(
                                "GVL." + param["PLCVariableName"], param["PLCVariableDataType"]
                            )
                        except Exception as e:
                            print(f"Error reading {param['PLCVariableName']}: {e}")
                            continue

                        mqtt_item_data["parameters"][param["MQTTVariableName"]] = x
                        col_name = param.get("columnName")

                        if col_name == "trip_status":
                            if _handle_trip_status_change(item, param, x, formatted_time, formatted_hr_min):
                                has_pump_trip_changed = True
                        elif col_name == "actual_status":
                            if _handle_actual_status_change(item, param, x, formatted_time):
                                has_pump_run_changed = True
                            item_table_data[col_name] = x

                        if param.get("dbWrite") and col_name:
                            item_table_data[col_name] = x

                    mqtt_obj["items"].append(mqtt_item_data)

                    if item.get("dbWrite"):
                        complete_database_set.append(item_table_data)

                    if has_pump_trip_changed or has_pump_run_changed:
                        db.insert_record(item_table_data)
                        if has_pump_trip_changed:
                            print("trip status changed ==>", item_table_data)

                    if has_pump_run_changed:
                        actual_status = item_table_data.get("actual_status")
                        if actual_status:
                            pump_name = item_table_data["name"]
                            alert_level = 1 if pump_name in FIRE_PUMP_NAMES else 3
                            _safe_insert_alert(f"{pump_name} has started", alert_level)
                        else:
                            _safe_insert_alert(f"{item_table_data['name']} switched OFF", 3)
                            print("insert actual status == False in alert table")
                        _safe_publish_mqtt(LIGHTBRIDGE_ALERT_TOPIC, "new-alert-notification")

                    complete_database_data.append(item_table_data)
            except Exception as exc:
                print(
                    f"Error polling controller {controller.get('controller_name', controller['controller_net_id'])}: {exc}"
                )
            finally:
                if plc_obj is not None:
                    with suppress(Exception):
                        plc_obj.close()

        if dt.minute == 0:
            if not dbWritten:
                # Local DB disabled for cloud deployment
                # db.transfer_and_delete_data(
                #     db.local_conn_params, db.cloud_conn_params, db.local_table, db.cloud_table
                # )
                if mqtt_obj["items"]:
                    db.insert_pump_records_batch(mqtt_obj["items"])
                dbWritten = True
                db.close_connections()
        else:
            dbWritten = False

        if mqtt_obj["items"]:
            _last_valid_data_sendable = data_sendable

        if gvl.sendMqttData:
            payload_to_send = data_sendable if mqtt_obj["items"] else _last_valid_data_sendable
            if payload_to_send is not None:
                print("sending one mqtt data")
                _safe_publish_mqtt(device_type["mqtt_topic"], json.dumps(payload_to_send))
            gvl.sendMqttData = False


def data_retrieval_repeater():
    while True:
        try:
            _process_one_cycle()
        except KeyboardInterrupt:
            raise
        except Exception as exc:
            print(f"❌ Unhandled error in polling cycle (continuing): {exc}")
            traceback.print_exc()
        time.sleep(1)


if __name__ == "__main__":
    gvl.validate_config()
    plc.check_controller_availability()
    mqtt.connect()
    try:
        data_retrieval_repeater()
    except KeyboardInterrupt:
        print("Shutting down Lightbridge pump monitor...")
    finally:
        for cleanup in (mqtt.disconnect, db.close_connections):
            with suppress(BaseException):
                cleanup()
