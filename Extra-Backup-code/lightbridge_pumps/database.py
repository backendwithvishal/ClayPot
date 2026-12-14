from contextlib import suppress
from datetime import datetime
import time
import gvl
import mysql.connector
from mysql.connector import Error


def _sanitize_conn_params(params):
    """Return a copy of MySQL connection kwargs with a safe connection timeout."""
    cleaned = {k: v for k, v in dict(params).items() if k != "enabled"}
    if "port" in cleaned and cleaned["port"] is not None:
        cleaned["port"] = int(cleaned["port"])
    cleaned.setdefault("connection_timeout", 10)
    return cleaned


db_config = gvl.config

# Cloud database connection parameters
cloud_conn_params = _sanitize_conn_params(db_config.get("database") or {})

# Local DB disabled for cloud deployment (no local MySQL on cloud/edge)
# local_conn_params = _sanitize_conn_params(
#     db_config.get("local_database")
#     or {
#         "host": "localhost",
#         "user": "root",
#         "password": "root",
#         "database": "lightbridge_db",
#     }
# )

# Table names
# local_table = "local_lightbridge_water_pumps"
cloud_table = "lightbridge_water_pumps"
alerts_table = "lightbridge_alerts"

_cloud_connection = None
# _local_connection = None

print("✅ Database configuration loaded successfully")


def _safe_rollback(conn):
    """Rollback safely without raising if the underlying socket already dropped."""
    if conn is None:
        return
    with suppress(Exception):
        conn.rollback()


def _safe_close_cursor(cursor):
    """Close a database cursor safely without raising."""
    if cursor is None:
        return
    with suppress(Exception):
        cursor.close()


def _safe_close_connection(conn, label=None):
    """Close a MySQL connection directly without raising."""
    if conn is None:
        return
    with suppress(Exception):
        conn.close()
        if label:
            print(f"✅ Closed {label} connection")


def _is_connection_alive(conn):
    """Return True if a cached MySQL connection is open and responsive."""
    if conn is None:
        return False
    try:
        if not conn.is_connected():
            return False
        conn.ping(reconnect=False, attempts=1, delay=0)
        return True
    except TypeError:
        try:
            conn.ping(reconnect=False)
            return True
        except Exception:
            return False
    except Exception:
        return False


def connect_with_retry(max_retries=3, wait_time=1, **kwargs):
    """Attempt to connect to MySQL with short exponential backoff on transient errors."""
    delay = wait_time
    last_err = None
    clean_kwargs = _sanitize_conn_params(kwargs)
    for attempt in range(max_retries):
        try:
            return mysql.connector.connect(**clean_kwargs)
        except Error as err:
            last_err = err
            print(f"❌ DB connection attempt {attempt + 1}/{max_retries} failed: {err}")
            if attempt < max_retries - 1:
                time.sleep(delay)
                delay *= 2
    raise ConnectionError(f"Could not establish database connection after {max_retries} retries: {last_err}")


def get_cloud_connection():
    """Get or create a reusable cloud MySQL connection."""
    global _cloud_connection
    if not cloud_conn_params.get("host"):
        return None
    if _is_connection_alive(_cloud_connection):
        return _cloud_connection

    _safe_close_connection(_cloud_connection)
    _cloud_connection = None

    try:
        _cloud_connection = connect_with_retry(**cloud_conn_params)
        print("✅ Cloud database connected")
        return _cloud_connection
    except Exception as e:
        print(f"❌ Failed to get cloud connection: {e}")
        _cloud_connection = None
        return None


# def get_local_connection():
#     """Get or create a reusable local MySQL connection."""
#     global _local_connection
#     if _is_connection_alive(_local_connection):
#         return _local_connection
#
#     _safe_close_connection(_local_connection)
#     _local_connection = None
#
#     try:
#         _local_connection = mysql.connector.connect(**local_conn_params)
#         return _local_connection
#     except Exception as e:
#         print(f"❌ Failed to get local connection: {e}")
#         _local_connection = None
#         return None


def close_connections():
    """Close cached cloud database connection."""
    global _cloud_connection  # , _local_connection

    cloud_conn, _cloud_connection = _cloud_connection, None
    # local_conn, _local_connection = _local_connection, None

    _safe_close_connection(cloud_conn, "cloud")
    # _safe_close_connection(local_conn, "local")


def _extract_pump_row(data, timestamp):
    """Normalize item_table_data or mqtt_item_data into a 7-column Lightbridge pump row."""
    if not isinstance(data, dict):
        raise ValueError(f"Invalid pump record payload: {data}")

    if "parameters" in data and isinstance(data["parameters"], dict):
        pump_id = data.get("item_id") or data.get("id")
        pump_name = data.get("item_name") or data.get("name")
        params = data["parameters"]
        run_status = bool(params.get("RunStatus", False))
        trip_status = bool(params.get("TripStatus", False))
        dp_status = False if pump_id in ("boosterPump1", "boosterPump2") else bool(params.get("DPStatus", False))
        actual_status = bool(params.get("ActualStatus", False))
    else:
        pump_id = data.get("id") or data.get("item_id")
        pump_name = data.get("name") or data.get("item_name")
        run_status = bool(data.get("run_status", False))
        trip_status = bool(data.get("trip_status", False))
        dp_status = False if pump_id in ("boosterPump1", "boosterPump2") else bool(data.get("DP_status", False))
        actual_status = bool(data.get("actual_status", False))

    if not pump_id or not pump_name:
        raise ValueError(f"Missing pump id or name in payload: {data}")

    return (
        str(pump_id),
        str(pump_name),
        run_status,
        trip_status,
        timestamp,
        dp_status,
        actual_status,
    )


def insert_record(data):
    """Insert one pump status record into cloud DB, falling back to local DB on failure."""
    global _cloud_connection
    print("data=-=-=-==-=", data)
    mydb = None
    mycursor = None
    try:
        mydb = get_cloud_connection()
        if mydb is None:
            raise ConnectionError("Cloud database unavailable")

        mycursor = mydb.cursor()
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        sql = (
            f"INSERT INTO {cloud_table} "
            "(pump_id,pump_name,run_status,trip_status,dt,DP_status,actual_status) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s)"
        )
        val = _extract_pump_row(data, timestamp)
        mycursor.execute(sql, val)
        mydb.commit()
        print(mycursor.rowcount, "record inserted.")
        return True
    except Exception as e:
        print(f"Error while inserting data to the cloud database: {e}")
        _safe_rollback(mydb)
        if not _is_connection_alive(mydb):
            _safe_close_connection(mydb)
            if mydb is _cloud_connection:
                _cloud_connection = None
        # local_insert_record(data)  # Local DB disabled for cloud deployment
        return False
    finally:
        _safe_close_cursor(mycursor)


# def local_insert_record(data):
#     """Buffer one pump status record into local MySQL when cloud DB insert fails."""
#     global _local_connection
#     print("data inserting in local db=-=-=-==-=")
#     mydb = None
#     mycursor = None
#     try:
#         mydb = get_local_connection()
#         if mydb is None:
#             raise ConnectionError("Local database unavailable")
#
#         mycursor = mydb.cursor()
#         timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
#         sql = (
#             f"INSERT INTO {local_table} "
#             "(pump_id,pump_name,run_status,trip_status,dt,DP_status,actual_status) "
#             "VALUES (%s,%s,%s,%s,%s,%s,%s)"
#         )
#         val = _extract_pump_row(data, timestamp)
#         mycursor.execute(sql, val)
#         mydb.commit()
#         print(mycursor.rowcount, "record inserted locally.")
#         return True
#     except Exception as e:
#         print(f"Error while inserting data to the local database: {e}")
#         _safe_rollback(mydb)
#         if not _is_connection_alive(mydb):
#             _safe_close_connection(mydb)
#             if mydb is _local_connection:
#                 _local_connection = None
#         return False
#     finally:
#         _safe_close_cursor(mycursor)
#
#
# def insert_pump_batch_to_local(pump_list):
#     """Insert a batch of pump records into the local buffering table."""
#     global _local_connection
#     if not pump_list:
#         return True
#     mydb = None
#     mycursor = None
#     try:
#         mydb = get_local_connection()
#         if mydb is None:
#             raise ConnectionError("Local database unavailable")
#
#         mycursor = mydb.cursor()
#         timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
#         sql = (
#             f"INSERT INTO {local_table} "
#             "(pump_id,pump_name,run_status,trip_status,dt,DP_status,actual_status) "
#             "VALUES (%s,%s,%s,%s,%s,%s,%s)"
#         )
#         values = []
#         for pump in pump_list:
#             try:
#                 values.append(_extract_pump_row(pump, timestamp))
#             except ValueError as err:
#                 print(f"⚠️ Skipping invalid local pump record: {err}")
#
#         if not values:
#             return False
#
#         mycursor.executemany(sql, values)
#         mydb.commit()
#         print(f"{mycursor.rowcount} records inserted locally.")
#         return True
#     except Exception as e:
#         print(f"Error while batch inserting data to the local database: {e}")
#         _safe_rollback(mydb)
#         if not _is_connection_alive(mydb):
#             _safe_close_connection(mydb)
#             if mydb is _local_connection:
#                 _local_connection = None
#         return False
#     finally:
#         _safe_close_cursor(mycursor)


def insert_pump_records_batch(pump_list):
    """Batch-insert hourly pump records into cloud DB."""
    global _cloud_connection
    if not pump_list:
        return True

    mydb = None
    mycursor = None
    try:
        mydb = get_cloud_connection()
        if mydb is None:
            print("⚠️ Cloud DB unavailable for batch insert.")
            # return insert_pump_batch_to_local(pump_list)
            return False

        mycursor = mydb.cursor()
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        sql = (
            f"INSERT INTO {cloud_table} "
            "(pump_id,pump_name,run_status,trip_status,dt,DP_status,actual_status) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s)"
        )

        valid_pumps = []
        values = []
        for pump in pump_list:
            try:
                values.append(_extract_pump_row(pump, timestamp))
                valid_pumps.append(pump)
            except ValueError as err:
                print(f"⚠️ Skipping invalid pump record: {err}")

        if not values:
            return False

        try:
            mycursor.executemany(sql, values)
            mydb.commit()
            print(f"{len(values)} hourly pump records inserted into cloud database.")
            return True
        except Exception as batch_err:
            print(f"❌ Cloud batch insert failed: {batch_err}")
            _safe_rollback(mydb)
            if not _is_connection_alive(mydb):
                _safe_close_connection(mydb)
                _cloud_connection = None
                reconnected = get_cloud_connection()
                if reconnected is None:
                    # return insert_pump_batch_to_local(valid_pumps)
                    return False
                mydb = reconnected
                _safe_close_cursor(mycursor)
                mycursor = mydb.cursor()

            failed_pumps = []
            for pump_obj, val in zip(valid_pumps, values, strict=True):
                try:
                    mycursor.execute(sql, val)
                    mydb.commit()
                except Exception as row_err:
                    print(f"❌ Failed individual insert for {val[0]}: {row_err}")
                    _safe_rollback(mydb)
                    failed_pumps.append(pump_obj)

            if failed_pumps:
                # insert_pump_batch_to_local(failed_pumps)
                return False
            return True
    except Exception as e:
        print(f"Error while batch inserting data to the cloud database: {e}")
        _safe_rollback(mydb)
        # insert_pump_batch_to_local(pump_list)
        return False
    finally:
        _safe_close_cursor(mycursor)


def get_previous_em_records():
    mydb = None
    mycursor = None
    try:
        mydb = mysql.connector.connect(**cloud_conn_params)
        mycursor = mydb.cursor()

        readings = []
        for meter_id in ("em5", "em6", "em8"):
            sql = "SELECT kwh FROM quantum_electric_meters WHERE meter_id=%s and kwh>0 ORDER BY id desc LIMIT 1"
            mycursor.execute(sql, (meter_id,))
            rows = mycursor.fetchall()
            readings.append(rows[0][0] if rows else 0)

        return readings
    except Exception as e:
        print(f"Error while retrieving em5,em6,em8 data from database: {e}")
        return [0, 0, 0]
    finally:
        _safe_close_cursor(mycursor)
        _safe_close_connection(mydb)


def insert_air_quality_record(data):
    mydb = None
    mycursor = None
    try:
        mydb = mysql.connector.connect(**cloud_conn_params)
        mycursor = mydb.cursor()

        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        sql = "INSERT INTO quantum_air_quality(loc,dt,temp,rh,co2,pm25,pm10,tvoc)"
        sql = sql + " VALUES (%s,%s,%s,%s,%s,%s,%s,%s)"
        val = (data["id"], timestamp, data["temp"], data["rh"], data["co2"], data["pm25"], data["pm10"], data["tvoc"])
        mycursor.execute(sql, val)
        mydb.commit()
        return True
    except Exception as e:
        print(f"Error while inserting Air Quality data to the database: {e}")
        _safe_rollback(mydb)
        return False
    finally:
        _safe_close_cursor(mycursor)
        _safe_close_connection(mydb)


# def transfer_and_delete_data(local_conn_params_arg, cloud_conn_params_arg, local_tbl, cloud_tbl):
#     """Transfer buffered records from local MySQL table to cloud MySQL table and clear local."""
#     close_connections()
#     local_conn = None
#     cloud_conn = None
#     local_cursor = None
#     cloud_cursor = None
#     try:
#         print("inside the transfer(((())))")
#         local_conn = mysql.connector.connect(**_sanitize_conn_params(local_conn_params_arg))
#         local_cursor = local_conn.cursor()
#
#         local_cursor.execute("SHOW TABLES LIKE %s", (local_tbl,))
#         if not local_cursor.fetchone():
#             print(f"Local table '{local_tbl}' does not exist yet.")
#             return
#
#         local_cursor.execute(f"SELECT COUNT(*) FROM {local_tbl}")
#         count_row = local_cursor.fetchone()
#         record_count = int(count_row[0]) if count_row else 0
#         print("record,===>", record_count)
#
#         if record_count == 0:
#             print("No data to transfer=====.")
#             return
#
#         local_cursor.execute(f"SELECT * FROM {local_tbl}")
#         rows = local_cursor.fetchall()
#         description = local_cursor.description
#         if not description:
#             print("No column metadata returned from local table.")
#             return
#
#         cloud_conn = connect_with_retry(**cloud_conn_params_arg)
#         print("cloud_conn", cloud_conn)
#         cloud_cursor = cloud_conn.cursor()
#
#         column_names = [col[0] for col in description if col[0] != "id"]
#         keep_indices = [i for i, col in enumerate(description) if col[0] != "id"]
#         columns = ", ".join(column_names)
#         placeholders = ", ".join(["%s"] * len(column_names))
#
#         sql_insert_query = f"INSERT INTO {cloud_tbl} ({columns}) VALUES ({placeholders})"
#         filtered_rows = [tuple(row[i] for i in keep_indices) for row in rows]
#         cloud_cursor.executemany(sql_insert_query, filtered_rows)
#         cloud_conn.commit()
#         print(f"{cloud_cursor.rowcount} records inserted into cloud database.")
#
#         local_cursor.execute(f"DELETE FROM {local_tbl}")
#         local_conn.commit()
#         print(f"All records deleted from local table '{local_tbl}'.")
#     except Exception as error:
#         print("Error:", error)
#         _safe_rollback(cloud_conn)
#     finally:
#         _safe_close_cursor(local_cursor)
#         _safe_close_connection(local_conn)
#         _safe_close_cursor(cloud_cursor)
#         _safe_close_connection(cloud_conn)


def insert_pump_trip_alert(msg, level):
    """Insert an alert record into lightbridge_alerts without leaking connections."""
    global _cloud_connection
    mydb = None
    mycursor = None
    try:
        mydb = get_cloud_connection()
        if mydb is None:
            raise ConnectionError("Cloud database unavailable")

        mycursor = mydb.cursor()
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        sql = f"INSERT INTO {alerts_table} (dt,type,message,ack) VALUES (%s,%s,%s,%s)"
        val = (timestamp, level, msg, 0)
        mycursor.execute(sql, val)
        mydb.commit()
        print(mycursor.rowcount, " alert record inserted.")
        return True
    except Exception as e:
        print(f"Error while inserting data to the alert table: {e}")
        _safe_rollback(mydb)
        if not _is_connection_alive(mydb):
            _safe_close_connection(mydb)
            if mydb is _cloud_connection:
                _cloud_connection = None
        return False
    finally:
        _safe_close_cursor(mycursor)
