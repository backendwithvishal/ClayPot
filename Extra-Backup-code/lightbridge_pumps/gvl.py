import json
import os
from plc_ads import PYADS_AVAILABLE, pyads

LOCAL_DEV_DRY_RUN = False


client_id = 15
location_id=7
zone_id=11
zone_name=''

#controller_net_id="5.103.235.210.1.1"
controller_port = 851 # use 801 for tc2, use 851 for tc3
plc_val_prefix = '.' # use . for tc2, use .GVL for tc3

# mqtt_broker_details = {
#     'server_url' : 'mqtt://fortuitous-optician.cloudmqtt.com',
#     'user' : 'geopcxoy',
#     'pass' : 'osn07Rx4Eu-C',
#     'port' : 1883,
#     'ssl_port' : 8883,
#     'websockets_port' : 443
# }

sendMqttData = False
# Current project directory
PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))

# Parent directory where config.json is located
PARENT_DIR = os.path.dirname(PROJECT_DIR)

def _resolve_config_path():
    """Resolve config.json path from env override, parent dir, project dir, or cwd."""
    env_path = os.environ.get("LIGHTBRIDGE_CONFIG_PATH")
    if env_path:
        if os.path.isfile(env_path):
            return env_path
        raise FileNotFoundError(f"LIGHTBRIDGE_CONFIG_PATH points to a missing file: '{env_path}'.")

    for candidate in (
        os.path.join(PARENT_DIR, "config.json"),
        os.path.join(PROJECT_DIR, "config.json"),
        os.path.join(os.getcwd(), "config.json"),
    ):
        if os.path.isfile(candidate):
            return candidate

    return None


def _load_config():
    global LOCAL_DEV_DRY_RUN
    cfg_path = _resolve_config_path()
    if cfg_path is not None:
        LOCAL_DEV_DRY_RUN = False
        with open(cfg_path, "r", encoding="utf-8") as file:
            return cfg_path, json.load(file)

    if (
        os.environ.get("LIGHTBRIDGE_MOCK_PLC") == "1"
        and os.environ.get("LIGHTBRIDGE_MOCK_MQTT") == "1"
    ) or not PYADS_AVAILABLE:
        LOCAL_DEV_DRY_RUN = True
        pyads._mock_enabled = True
        print("⚠️ No config.json or TwinCAT ADS DLL found; running in LOCAL DEV DRY-RUN mode.")
        return None, {"mqtt": {}, "database": {}}

    LOCAL_DEV_DRY_RUN = False
    parent_cfg = os.path.join(PARENT_DIR, "config.json")
    local_cfg = os.path.join(PROJECT_DIR, "config.json")
    raise FileNotFoundError(
        f"config.json not found. Checked '{parent_cfg}' and '{local_cfg}'. "
        "On the edge/cloud machine place config.json in the parent folder (C:\\claypot\\edge\\config.json), "
        "or for local dry-run set LIGHTBRIDGE_MOCK_PLC=1 and LIGHTBRIDGE_MOCK_MQTT=1."
    )


CONFIG_JSON_PATH, config = _load_config()


def validate_config():
    """Fail fast on startup if config still contains template placeholder values."""
    if LOCAL_DEV_DRY_RUN or (
        os.environ.get("LIGHTBRIDGE_MOCK_PLC") == "1"
        and os.environ.get("LIGHTBRIDGE_MOCK_MQTT") == "1"
    ):
        return

    placeholders = {
        "your-mqtt-broker-host",
        "your-mqtt-username",
        "your-mqtt-password",
        "your-rds-host",
        "your-db-user",
        "your-db-password",
    }
    bad_fields = []
    required_fields = {
        "mqtt": ("server_url",),
        "database": ("host", "user", "database"),
    }
    for section, required_keys in required_fields.items():
        section_cfg = config.get(section)
        if not isinstance(section_cfg, dict):
            bad_fields.append(section)
            continue
        for req_key in required_keys:
            val = section_cfg.get(req_key)
            if not isinstance(val, str) or not val.strip():
                bad_fields.append(f"{section}.{req_key}")
        for key, value in section_cfg.items():
            if isinstance(value, str) and value.strip() in placeholders:
                bad_fields.append(f"{section}.{key}")
    if bad_fields:
        raise ValueError(
            "config.json has missing or placeholder values for: "
            + ", ".join(bad_fields)
            + ". Replace them with real credentials (from C:\\claypot\\edge\\config.json) before starting."
        )


# ============================================================
# MQTT CONFIGURATION
# ============================================================

mqtt_broker_details = config.get("mqtt") or {}

print("✅ MQTT configuration loaded successfully")

email_details = {
    'url' : 'https://l94nyfvaf3.execute-api.ap-south-1.amazonaws.com/v1/device_update_status',
    'username' : 'quantum_email_alerts_username',
    'password' : 'pwd_email_alerts_user'
}

parameter_list = [
    {
        "device_type" : "pumps",
        "mqtt_topic" : "lightbridgepumps",
        "table" : "lightbridge_water_pumps",
        "frequency" : 3600,
        "counter" : 0,
        "controllers" : [
            {
                "controller_name": "domestic-flushing-cx",
                "controller_net_id": '192.168.20.60.1.1',
                "dbWrite" : True,
                "controllerObj": None,
                "items" : [
                            
                    {
                        "id" : "domesticPump1",
                        "name" : "Domestic Pump 1",
                        "parameters" : [
                            {
                                "PLCVariableName" : "domesticPump1RunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "domesticPump1TripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "domesticPump1DpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "domesticPump1ActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
   
                    },
                    {
                        "id" : "domesticPump2",
                        "name" : "Domestic Pump 2",
                        "parameters" : [
                            {
                                "PLCVariableName" : "domesticPump2RunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "domesticPump2TripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                                                        {
                                "PLCVariableName" : "domesticPump2DpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "domesticPump2ActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
   
                    },
                    {
                        "id" : "flushingPump1",
                        "name" : "Flushing Pump 1",
                        "parameters" : [
                            {
                                "PLCVariableName" : "flushingPump1RunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "flushingPump1TripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "flushingPump1DpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "flushingPump1ActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
   
                    },
                    {
                        "id" : "flushingPump2",
                        "name" : "Flushing Pump 2",
                        "parameters" : [
                            {
                                "PLCVariableName" : "flushingPump2RunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "flushingPump2TripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                                                        {
                                "PLCVariableName" : "flushingPump2DpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "flushingPump2ActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },

                        ]
   
                    },
                 
                   
                ]
            },#end 1st controller
            {
                "controller_name": "fire-pumps-cx",
                "controller_net_id": '192.168.20.56.1.1',
                "dbWrite" : True,
                "controllerObj": None,
                "items" : [
                    {
                        "id" : "sprinklerJockeyPump",
                        "name" : "Sprinkler Jockey Pump",
                        "parameters" : [
                            {
                                "PLCVariableName" : "sprinklerJockeyPumpRunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "sprinklerJockeyPumpTripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "sprinklerJockeyPumpDpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "sprinklerJockeyPumpActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
   
                    },
                    {
                        "id" : "sprinklerMainPump",
                        "name" : "Sprinkler Main Pump",
                        "parameters" : [
                            {
                                "PLCVariableName" : "sprinklerMainPumpRunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "sprinklerMainPumpTripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "sprinklerMainPumpDpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "sprinklerMainPumpActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
   
                    },
                    {
                        "id" : "boosterPump1",
                        "name" : "Booster Pump 1",
                        "parameters" : [
                            {
                                "PLCVariableName" : "boosterPump1RunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "boosterPump1TripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            # {
                            #     "PLCVariableName" : "boosterPump1DpStatus",
                            #     "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                            #     "MQTTVariableName" : "DPStatus",
                            #     "columnName" : "DP_status",
                            #     #"columnName": "sensor_value",
                            #     "lastValue" : None,
                            #     "dbWrite":True,   
                            # },
                            {
                                "PLCVariableName" : "boosterPump1ActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
   
                    },
                    {
                        "id" : "boosterPump2",
                        "name" : "Booster Pump 2",
                        "parameters" : [
                            {
                                "PLCVariableName" : "boosterPump2RunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "boosterPump2TripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            # {
                            #     "PLCVariableName" : "boosterPump1DpStatus",
                            #     "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                            #     "MQTTVariableName" : "DPStatus",
                            #     "columnName" : "DP_status",
                            #     #"columnName": "sensor_value",
                            #     "lastValue" : None,
                            #     "dbWrite":True,   
                            # },
                            {
                                "PLCVariableName" : "boosterPump2ActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
   
                    },
                    {
                        "id" : "curtainPump",
                        "name" : "curtain Pump",
                        "parameters" : [
                            {
                                "PLCVariableName" : "curtainPumpRunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "curtainPumpDpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                           
                            {
                                "PLCVariableName" : "curtainPumpActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                             {
                                "PLCVariableName" : "curtainPumpTripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
                        
   
                    },
                    {
                        "id" : "hydrantJockeyPump",
                        "name" : "Hydrant Jockey Pump",
                        "parameters" : [
                            {
                                "PLCVariableName" : "hydrantJockeyPumpRunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "hydrantJockeyPumpTripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                                                        {
                                "PLCVariableName" : "hydrantJockeyPumpDpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "hydrantJockeyPumpActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
   
                    },
                    {
                        "id" : "hydrantMainPump",
                        "name" : "Hydrant Main Pump",
                        "parameters" : [
                            {
                                "PLCVariableName" : "hydrantMainPumpRunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "hydrantMainPumpTripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "hydrantMainPumpDpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "hydrantMainPumpActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
   
                    },  
                    {
                        "id" : "dieselPump",
                        "name" : "Diesel Pump",
                        "parameters" : [
                            {
                                "PLCVariableName" : "dieselPumpRunStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "RunStatus",
                                "columnName" : "run_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "dieselPumpTripStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "TripStatus",
                                "columnName" : "trip_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,
                                #"default_value":21
                            },
                                                        {
                                "PLCVariableName" : "dieselPumpDpStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "DPStatus",
                                "columnName" : "DP_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                            {
                                "PLCVariableName" : "dieselPumpActualStatus",
                                "PLCVariableDataType" : pyads.PLCTYPE_BOOL,
                                "MQTTVariableName" : "ActualStatus",
                                "columnName" : "actual_status",
                                #"columnName": "sensor_value",
                                "lastValue" : None,
                                "dbWrite":True,   
                            },
                        ]
   
                    },                                     
                ]
            },
                    # Controller 2 
           
        ]
    }
        ]



pyads_datatype_map = {
    'REAL' : pyads.PLCTYPE_REAL,
    'BOOL' : pyads.PLCTYPE_BOOL
}

previous_temperature_reading = 0
temperature_difference_trigger = 0.005
fan_trigger_temperature = 30
fan_mode = 0 #0- auto,1-manual
fan_status=0