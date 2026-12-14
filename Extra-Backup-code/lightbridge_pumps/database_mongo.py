import datetime
import importlib

try:
    pymongo = importlib.import_module("pymongo")
except ImportError:
    pymongo = None


def _get_collection():
    """Return the local MongoDB monitoring collection, raising clearly if pymongo is missing."""
    if pymongo is None:
        raise ImportError(
            "pymongo is not installed. Install it with 'pip install pymongo' to use database_mongo."
        )
    myclient = pymongo.MongoClient("mongodb://localhost:27017/")
    mydb = myclient["octopus"]
    return myclient, mydb["octopus-server-room-monitoring-log"]


def insert_param_record(
    device_id, device_name, param_id, param_name, value, setpoint_low, setpoint_high, isAlarm
):
    print("inserting record to local DB")
    myclient, mycol = _get_collection()
    try:
        dt = datetime.datetime.now()
        dt_str = (
            f"{dt.year}-{dt.month}-{dt.day} {dt.hour}:{dt.minute}:{dt.second}"
        )
        mydict = {
            "device_id": device_id,
            "device_name": device_name,
            "param_id": param_id,
            "param_name": param_name,
            "value": value,
            "dt": dt_str,
            "setpoint_low": setpoint_low,
            "setpoint_high": setpoint_high,
            "isAlarm": isAlarm,
        }
        x = mycol.insert_one(mydict)
        print(x.inserted_id)
    finally:
        myclient.close()


def get_all_records():
    myclient, mycol = _get_collection()
    try:
        return list(mycol.find())
    finally:
        myclient.close()


def delete_record_by_id(record_id):
    myclient, mycol = _get_collection()
    try:
        myquery = {"_id": record_id}
        mycol.delete_one(myquery)
        print("local record deleted._id:" + str(record_id))
    finally:
        myclient.close()
