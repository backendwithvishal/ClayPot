import os
import ssl
import time
from urllib.parse import urlparse
import paho.mqtt.client as mqtt
import gvl

_tls_configured = False
_loop_started = False


def _is_mock_mqtt():
    return os.environ.get("LIGHTBRIDGE_MOCK_MQTT") == "1" or getattr(gvl, "LOCAL_DEV_DRY_RUN", False)


def _normalize_broker_host(server_url):
    """Strip accidental URI schemes or paths from broker hostname."""
    raw = (server_url or "").strip()
    if "://" in raw:
        parsed = urlparse(raw)
        if parsed.hostname:
            return parsed.hostname
    return raw.split("/")[0]


def _create_mqtt_client():
    """Create paho MQTT client compatible with both paho-mqtt 1.x and 2.x."""
    callback_ver = getattr(mqtt, "CallbackAPIVersion", None)
    if callback_ver is not None:
        return mqtt.Client(callback_ver.VERSION1)
    return mqtt.Client()


def handle_message(topic, payload):
    if topic == "lightbridgepumps-ask":
        print("request for data from client....")
        if payload == "send-data":
            gvl.sendMqttData = True


def on_connect(client, userdata, flags, rc):
    print("rc: " + str(rc))
    client.subscribe("lightbridgepumps-ask")


def on_disconnect(client, userdata, rc):
    print(f"MQTT disconnected (rc={rc}); paho background loop will handle reconnection.")


def on_message(client, obj, msg):
    handle_message(msg.topic, msg.payload.decode("utf-8"))


def on_publish(client, obj, mid):
    pass


def on_subscribe(client, obj, mid, granted_qos):
    print("Subscribed: " + str(mid) + " " + str(granted_qos))
    print("subscribe")


def on_log(client, obj, level, string):
    print(string)


mqttc = _create_mqtt_client()
mqttc.on_message = on_message
mqttc.on_connect = on_connect
mqttc.on_disconnect = on_disconnect
mqttc.on_publish = on_publish
mqttc.on_subscribe = on_subscribe


def connect():
    global _tls_configured, _loop_started
    if _is_mock_mqtt():
        print("rc: 0 (mock MQTT)")
        print("Subscribed: 1 (0,)")
        print("subscribe")
        return

    is_mqtt_connected = False
    while not is_mqtt_connected:
        try:
            broker = gvl.mqtt_broker_details
            host = _normalize_broker_host(broker["server_url"])
            user = broker.get("user")
            password = broker.get("pass")
            port = int(broker.get("port", 8883))

            if user:
                mqttc.username_pw_set(user, password)

            use_tls = broker.get("use_tls", port == 8883)
            if use_tls and not _tls_configured:
                tls_ver = getattr(ssl, "PROTOCOL_TLS_CLIENT", ssl.PROTOCOL_TLSv1_2)
                mqttc.tls_set(tls_version=tls_ver)
                _tls_configured = True

            if hasattr(mqttc, "reconnect_delay_set"):
                mqttc.reconnect_delay_set(min_delay=1, max_delay=60)

            mqttc.connect(host, port)
            if not _loop_started:
                mqttc.loop_start()
                _loop_started = True
            is_mqtt_connected = True
        except Exception as exc:
            print(f"...unable to connect to MQTT: {exc}")
            time.sleep(10)
            is_mqtt_connected = False


def subscribe(topic):
    mqttc.subscribe(topic, 0)


def publish(topic, message):
    if _is_mock_mqtt():
        print(f"[MOCK MQTT] publish -> {topic}: {message}")
        return None
    try:
        return mqttc.publish(topic, message)
    except Exception as exc:
        print(f"Error publishing MQTT message to {topic}: {exc}")
        return None


def disconnect():
    """Stop the MQTT network loop and disconnect cleanly during shutdown."""
    global _loop_started
    if _is_mock_mqtt():
        return
    try:
        if _loop_started:
            mqttc.loop_stop()
            _loop_started = False
    except Exception:
        pass
    try:
        mqttc.disconnect()
    except Exception:
        pass
