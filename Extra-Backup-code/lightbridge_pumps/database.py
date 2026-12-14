import mysql.connector
from datetime import datetime
import gvl

import json
import os



# Get the directory where database.py is located
PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))

# Go one level up to the parent folder
PARENT_DIR = os.path.dirname(PROJECT_DIR)

# Path to external config.json
CONFIG_JSON_PATH = os.path.join(PARENT_DIR, "config.json")


# Load database configuration
with open(CONFIG_JSON_PATH, "r") as file:
    db_config = json.load(file)

# Cloud database connection parameters
cloud_conn_params = db_config["database"]

print("✅ Database configuration loaded successfully")


print ("database connected")




def insert_record(data):
    print("data=-=-=-==-=",data)
    try:
      mydb = mysql.connector.connect(**cloud_conn_params)


      mycursor = mydb.cursor()

      timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
      sql = "INSERT INTO lightbridge_water_pumps (pump_id,pump_name,run_status,trip_status,dt,DP_status,actual_status)"
      sql = sql +" VALUES (%s,%s,%s,%s,%s,%s,%s)"
      # print("@@@==>",data)
      # print("{[]}==>",data['parameters']['RunStatus'])
      # if 'meter_id' not in data or 'meter_name' not in data:
      #       print("Error: 'meter_id' or 'meter_name' is missing from the data.")
      #       return
      

      if 'run_status' in data:
        if (data['id'] == 'boosterPump2' or data['id'] == 'boosterPump1'):
          val = (
              data['id'],
              data['name'],
              data['run_status'],
              data['trip_status'],
              timestamp,
              False,
              data['actual_status'],
          )
        else:

          val = (
              data['id'],
              data['name'],
              data['run_status'],
              data['trip_status'],
              timestamp,
              data['DP_status'],
              data['actual_status'],
          )

      else:
          if (data['item_id'] == 'boosterPump2' or data['item_id'] == 'boosterPump1'):
            val = (
              data['item_id'],
              data['item_name'],
              data['parameters']['RunStatus'],
              data['parameters']['TripStatus'],
              timestamp,
              False,
              data['parameters']['ActualStatus']
          )
          else:
            val = (
              data['item_id'],
              data['item_name'],
              data['parameters']['RunStatus'],
              data['parameters']['TripStatus'],
              timestamp,
              data['parameters']['DPStatus'],
              data['parameters']['ActualStatus']
          )
              
            

          


      
      # print("valuessss==>",val)
      # val = (data["meter_id"],data["meter_name"],data["total_watts"],data["power_factor"],data["VLL_average"],data["VLN_average"],data["avg_ampere"],data["kwh"],timestamp)
      mycursor.execute(sql, val)
      mydb.commit()
      print(mycursor.rowcount, "record inserted.")
      mycursor.close()
      mydb = None
    except:
      print("Error while inserting data to the cloud database")
      local_insert_record(data)
    finally:
      # Close cursor
      if mycursor:
          mycursor.close()
      # Close connection
      if mydb:
          mydb.close()


def local_insert_record(data):
    print("data inserting in local db=-=-=-==-=")
    try:
      mydb = mysql.connector.connect(
        host="localhost",
        user="root",
        password="root",
        database="lightbridge_db"
      )

      mycursor = mydb.cursor()

      timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
      sql = "INSERT INTO local_lightbridge_water_pumps (pump_id,pump_name,run_status,trip_status,dt,DP_status,actual_status)"
      sql = sql +" VALUES (%s,%s,%s,%s,%s,%s,%s)"
      # print("(())==>",data)
      
      # if 'meter_id' not in data or 'meter_name' not in data:
      #       print("Error: 'meter_id' or 'meter_name' is missing from the data.")
      #       return
      if 'run_status' in data:
          val = (
              data['id'],
              data['name'],
              data['run_status'],
              data['trip_status'],
              timestamp,
              data['DP_status'],
              data['actual_status'],
          )
      else:
          val = (
              data['item_id'],
              data['item_name'],
              data['parameters']['RunStatus'],
              data['parameters']['TripStatus'],
              timestamp,
              data['parameters']['DPStatus'],
              data['parameters']['ActualStatus']
          )
      # print("valuessss==>",val)
      # val = (data["meter_id"],data["meter_name"],data["total_watts"],data["power_factor"],data["VLL_average"],data["VLN_average"],data["avg_ampere"],data["kwh"],timestamp)
      mycursor.execute(sql, val)
      mydb.commit()
      print(mycursor.rowcount, "record inserted locally.")
      mycursor.close()
      mydb = None
    except:
      print("Error while inserting data to the database")  
    finally:
      # Close cursor
      if mycursor:
          mycursor.close()
      # Close connection
      if mydb:
          mydb.close()

def get_previous_em_records():
  try:
    mydb = mysql.connector.connect(**cloud_conn_params)


    mycursor = mydb.cursor()

    sql = "SELECT kwh FROM quantum_electric_meters WHERE meter_id='em5' and kwh>0 ORDER BY id desc LIMIT 1"
    # or meter_id='em6' or meter_id='em8'"
    mycursor.execute(sql)
    x=mycursor.fetchall()
    em5PrevKwh = x[0][0]

    sql = "SELECT kwh FROM quantum_electric_meters WHERE meter_id='em6' and kwh>0 ORDER BY id desc LIMIT 1"
    # or meter_id='em6' or meter_id='em8'"
    mycursor.execute(sql)
    x=mycursor.fetchall()
    em6PrevKwh = x[0][0]
    
    sql = "SELECT kwh FROM quantum_electric_meters WHERE meter_id='em8' and kwh>0 ORDER BY id desc LIMIT 1"
    # or meter_id='em6' or meter_id='em8'"
    mycursor.execute(sql)
    x=mycursor.fetchall()
    em8PrevKwh = x[0][0]

    mycursor.close()
    mydb = None

    return [em5PrevKwh,em6PrevKwh,em8PrevKwh]
  except:
    print("Error while retrieving em5,em6,em8 data from database")
    return [0,0,0]
  finally:
      # Close cursor
      if mycursor:
          mycursor.close()
      # Close connection
      if mydb:
          mydb.close()

def insert_air_quality_record(data):
    # print(data)
    try:
      mydb = mysql.connector.connect(**cloud_conn_params)


      mycursor = mydb.cursor()

      timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
      sql = "INSERT INTO quantum_air_quality(loc,dt,temp,rh,co2,pm25,pm10,tvoc)"
      sql = sql +" VALUES (%s,%s,%s,%s,%s,%s,%s,%s)"
      val = (data["id"],timestamp,data["temp"],data["rh"],data["co2"],data["pm25"],data["pm10"],data["tvoc"])
      mycursor.execute(sql, val)
      mydb.commit()
      # print(mycursor.rowcount, "Air quality record inserted.")
      mycursor.close()
      mydb = None
      return True
    except:
      print("Error while inserting Air Quality data to the database")  
      return False
    finally:
      # Close cursor
      if mycursor:
          mycursor.close()
      # Close connection
      if mydb:
          mydb.close()


local_conn_params = {
    'host': 'localhost',
    'user': 'root',
    'password': 'root',
    'database': 'lightbridge_db'
}

# Cloud database connection parameters


# Table names
local_table = 'local_lightbridge_water_pumps'
cloud_table = 'lightbridge_water_pumps'

def transfer_and_delete_data(local_conn_params, cloud_conn_params, local_table, cloud_table):
    local_conn = None
    cloud_conn = None
    try:
        print("inside the transfer(((())))")
        # Connect to the local database
        local_conn = mysql.connector.connect(**local_conn_params)
        local_cursor = local_conn.cursor()

        # Check if data exists in the local table
        local_cursor.execute(f"SELECT COUNT(*) FROM {local_table}")
        record_count = local_cursor.fetchone()[0]
        print("record,===>",record_count)

        if record_count == 0:
            print("No data to transfer=====.")
            return

        # Retrieve data from the local table
        local_cursor.execute(f"SELECT * FROM {local_table}")
        rows = local_cursor.fetchall()



        # Connect to the cloud database
        cloud_conn = mysql.connector.connect(**cloud_conn_params)
        print("cloud_conn",cloud_conn)
        cloud_cursor = cloud_conn.cursor()

        # Get the column names from the local table
        column_names = [i[0] for i in local_cursor.description if i[0] != 'id']
        columns = ', '.join(column_names)
        placeholders = ', '.join(['%s'] * len(column_names))

        # Insert data into the cloud table
        sql_insert_query = f"INSERT INTO {cloud_table} ({columns}) VALUES ({placeholders})"
        filtered_rows = [tuple(row[i] for i in range(len(row)) if local_cursor.description[i][0] != 'id')for row in rows]
        # print("filtered_row==00==>",filtered_rows)
        cloud_cursor.executemany(sql_insert_query, filtered_rows)
        cloud_conn.commit()
        print(f"{cloud_cursor.rowcount} records inserted into cloud database.")

        # # Delete data from the local table
        local_cursor.execute(f"DELETE FROM {local_table}")
        local_conn.commit()
        print(f"All records deleted from local table '{local_table}'.")

    except mysql.connector.Error as error:
        print("Error:", error)
    finally:
        if local_conn and local_conn.is_connected():
            local_cursor.close()
            local_conn.close()
        if cloud_conn and cloud_conn.is_connected():
            cloud_cursor.close()
            cloud_conn.close()

def insert_pump_trip_alert(msg,level):

    try:
      mydb = mysql.connector.connect(**cloud_conn_params)


      mycursor = mydb.cursor()

      timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
      sql = "INSERT INTO lightbridge_alerts (dt,type,message,ack)"
      sql = sql +" VALUES (%s,%s,%s,%s)"
      val = (timestamp,level,msg,0)
      mycursor.execute(sql, val)
      mydb.commit()
      print(mycursor.rowcount, " alert record inserted.")
      mycursor.close()
      mydb = None
      return True
    except:
      print("Error while inserting data to the alert table")
