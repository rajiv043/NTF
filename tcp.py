import asyncio
import json
import os
from datetime import datetime
import time
import pytz
from dotenv import load_dotenv
from pymodbus.client import AsyncModbusTcpClient
from pymodbus.exceptions import ModbusException
import asyncio
from influxdb_client import Point, InfluxDBClient, WritePrecision #type:ignore
from influxdb_client.client.write_api import SYNCHRONOUS ,ASYNCHRONOUS #type:ignore
import logging
import redis
import requests
import subprocess
load_dotenv()
Machine_Name = os.getenv("Machine_Name")
MEASUREMENT_NAME = Machine_Name
# Load environment variables
IST = pytz.timezone("Asia/Kolkata")
data_queue = asyncio.Queue()
modbus_lock = asyncio.Lock()

# Configuration
MODBUS_HOST = os.getenv("MODBUS_HOST", "192.100.245.3")
MODBUS_PORT = int(os.getenv("MODBUS_PORT", 502))
UNIT_ID = int(os.getenv("UNIT_ID", 1))
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", 5))

# Redis config
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
IP = os.getenv("IP_ADDRESS", "")
# Load tag configurations
with open("X_series_data.json", "r") as file:
    X_series_data = json.load(file)
with open("Y_series_data.json", "r") as file:
    Y_series_data = json.load(file)# Load tag configurations
with open("D_series_data.json", "r") as file:
    D_series_data = json.load(file)
with open("M_series_data.json", "r") as file:
    M_series_data = json.load(file)

#print("D_series_data \n", D_series_data)
# Connect to Redis
r = redis.Redis(host='localhost', port=6379, decode_responses=True)
class ModbusConnector:
    def __init__(self, ip, port=502, unit_id=1, retry_interval=5):
        self.ip = ip
        self.port = port
        self.unit_id = unit_id
        self.retry_interval = retry_interval
        self.client = None

    async def connect(self):
        while True:
            try:
                self.client = AsyncModbusTcpClient(self.ip, port=self.port)
                await self.client.connect()
                if self.client.connected:
                    print(f"[Modbus] Connected to {self.ip}:{self.port}")
                    return self.client
                else:
                    print(f"[Modbus] Connection failed, retrying in {self.retry_interval}s...")
            except ModbusException as e:
                print(f"[Modbus] Exception: {e}")
            except Exception as e:
                print(f"[Modbus] General error: {e}")
            await asyncio.sleep(self.retry_interval)

    async def ensure_connection(self):
        while True:
            if not self.client or not self.client.connected:
                print("[Modbus] Disconnected. Attempting reconnect...")
                await self.connect()
            await asyncio.sleep(10)  # Check connection health every 10 seconds

    async def close(self):
        if self.client and self.client.connected:
            await self.client.close()
            print("[Modbus] Connection closed.")

def get_redis_client(retry_interval=5):
    while True:
        try:
            r = redis.Redis(host='localhost', port=6379, decode_responses=True)
            # Ping to verify connection
            r.ping()
            return r
        except redis.exceptions.ConnectionError as e:
            print(f"[ERROR] Redis connection failed: {e}. Retrying in {retry_interval}s...")
            time.sleep(retry_interval)

async def read_x_series(client):
    r = redis.Redis(host='localhost', port=6379, decode_responses=True)
    while True:
        results = {}
        async with modbus_lock:
            for X_data in X_series_data:
                try:
                    response = await client.read_discrete_inputs(X_data["address"], count=1, slave=UNIT_ID)
                    if not response.isError():
                        results[X_data["Comment"]] = response.bits[0]
                    else:
                        print(f"Read error at address {X_data['address']}: {response}")
                except Exception as e:
                    print(f"Exception reading {X_data['address']}: {e}")
        try:
            Conveyor_Stop_Sensor = int(results.get("STEP_2_SN._FOR_CONVEYOR_STOP", False))
            r.set(f"{Machine_Name}Conveyor_Stop_Sensor", Conveyor_Stop_Sensor)
            # # r.publish(f"{Machine_Name}OVEN_Door2_Close", OVEN_Door2_Close)
            # r.set(f"{Machine_Name}OVEN_Door2_Close", OVEN_Door2_Close)
            Control_On = int(results.get("CONTROL_ON", True))
            # r.publish(f"{Machine_Name}Control_On", Control_On)
            r.set(f"{Machine_Name}Control_On", Control_On)
            #Field_Emergency
            # Field_Emergency = int(results.get("FIELD_EMG", True))
            # # r.publish(f"{Machine_Name}Field_Emergency", Field_Emergency)
            # r.set(f"{Machine_Name}Field_Emergency", Field_Emergency)
            # r.set(f"{Machine_Name}RUN_MODE",int(results["AUTO_SELECTION"] or 0))
        except redis.exceptions.BusyLoadingError:
            print("[REDIS] Redis is still loading, retrying in 2 seconds...")
            await asyncio.sleep(2)
            r = get_redis_client()
            continue
        except redis.exceptions.RedisError as e:
            print(f"[REDIS ERROR] {e}. Attempting reconnect...")
            r = get_redis_client()
            continue
        results["time"] = int(datetime.now(pytz.UTC).timestamp() * 1e9)
        results["read_time"] = datetime.now(IST).isoformat()
        await data_queue.put(results)
        await asyncio.sleep(1)

async def read_y_series(client):
    r = redis.Redis(host='localhost', port=6379, decode_responses=True)
    while True:
        results = {}
        async with modbus_lock:
            for Y_data in Y_series_data:
                try:
                    response = await client.read_coils(Y_data["address"], count = 1, slave=UNIT_ID)
                    if not response.isError():
                        results[Y_data["Comment"]] = response.bits[0]
                    else:
                        print(f"Read error at address {Y_data['address']}: {response}")
                except Exception as e:
                    print(f"Exception reading {Y_data['address']}: {e}")
        #set Tube_light status to redis for Run time calculation
        try:
            Tube_Light = int(results.get("TUBE_LIGHT_MAIN_OUT", False))
            r.set(f"{Machine_Name}Tube_Light", Tube_Light)
        except redis.exceptions.BusyLoadingError:
            print("[REDIS] Redis is still loading, retrying in 2 seconds...")
            await asyncio.sleep(2)
            r = get_redis_client()
            continue
        except redis.exceptions.RedisError as e:
            print(f"[REDIS ERROR] {e}. Attempting reconnect...")
            r = get_redis_client()
            continue
        results["time"] = int(datetime.now(pytz.UTC).timestamp() * 1e9)
        results["read_time"] = datetime.now(IST).isoformat()
        await data_queue.put(results)
        await asyncio.sleep(30)

async def read_d_series(client):
    while True:
        try:
            results = {}
            async with modbus_lock:
                for D_data in D_series_data:
                    try:
                        response = await client.read_holding_registers(D_data["address"], count = 1, slave=UNIT_ID)
                        if not response.isError():
                            results[D_data["Comment"]] = response.registers[0]
                        else:
                            print(f"Read error at address {D_data['address']}: {response}")
                    except Exception as e:
                        print(f"Exception reading {D_data['address']}: {e}")
                        continue
            results["time"] = int(datetime.now(pytz.UTC).timestamp() * 1e9)
            results["read_time"] = datetime.now(IST).isoformat()
        except Exception as e:
            logging.error(f"[RUNTIME LOOP ERROR] {e}", exc_info=True)
            await asyncio.sleep(5)
            continue
        await data_queue.put(results)
        await asyncio.sleep(1)

async def read_m_series(client):
    while True:
        try:
            results = {}
            async with modbus_lock:
                for M_data in M_series_data:
                    try:
                        response = await client.read_coils(M_data["address"], count = 1, slave=UNIT_ID)
                        if not response.isError():
                            results[M_data["Comment"]] = response.bits[0]
                        else:
                            print(f"Read error at address {M_data['address']}: {response}")
                    except Exception as e:
                        print(f"Exception reading {M_data['address']}: {e}")
                        continue

            results["time"] = int(datetime.now(pytz.UTC).timestamp() * 1e9)
            results["read_time"] = datetime.now(IST).isoformat()
            await data_queue.put(results)
        except Exception as e:
            logging.error(f"[RUNTIME LOOP ERROR] {e}", exc_info=True)
            await asyncio.sleep(5)
            continue
        await asyncio.sleep(30)

def safe_float(val, default=0.0):
    try:
        return float(val)
    except (TypeError, ValueError):
        return default

async def fetch_and_send():
    while True:
        try:
            # Connect to Redis
            r = redis.Redis(host='localhost', port=6379, decode_responses=True)
            data_HRP = {}
            current_hour = datetime.now().hour
            # Fetch all OEE-related variables
            data_keys = [
                "Run_Time",
                "unscheduled_power_off_time",
                "scheduled_power_off_time",
                "Cycle_Count",
                "Avg_Cycle_Time",
                "Availability",
                "Utilization",
                "Productivity",
                "Quality",
                "OEE"
            ]

            for i in range(24):
                key = f"HRP{i:02}"  # Use "00", "01", ..., "23"
                data_HRP[key] = safe_float(r.get(f"{Machine_Name}{key}") or 0.0)
                # print(f"{key}: {data_HRP[key]}")
            for j in range(10):
                data_HRP[f"HRP{j}"] = safe_float(data_HRP[f"HRP0{j}"])
            if 7 <= current_hour <= 18:
                # Shift A: 07 to 18
                pph_sum = sum(data_HRP[f"HRP{i:02}"] for i in range(7, 19))
                hours_elapsed = current_hour - 7
            else:
                # Shift B: 19 to 23 and 00 to 06
                pph_sum = sum(data_HRP[f"HRP{i:02}"] for i in list(range(19, 24)) + list(range(0, 7)))
                if current_hour >= 19:
                    hours_elapsed = current_hour - 19
                else:
                    hours_elapsed = (24 - 19) + (current_hour)
            if hours_elapsed > 0:
                pph_avg = safe_float(pph_sum / (hours_elapsed+1))
            elif hours_elapsed == 0:
                pph_avg = safe_float(pph_sum)
            else:
                pph_avg = 0.0
            r.set(f"{Machine_Name}PPH_AVG", float(pph_avg))
            data_HRP["PPH_AVG"] = float((pph_avg))
            print(f"PPH_AVG:{data_HRP['PPH_AVG']}")
            data = {
                key: float(r.get(f"{Machine_Name}{key}") or 0.0)
                for key in data_keys
            }
            Shift_Name = str(r.get("Shift_Name") or "Shift_1")
            data["PRTCNT"] = safe_float(r.get(f"{Machine_Name}Cycle_Count") or 0.0)
            data["RM"] = int(r.get("MS") or 0)
            data["UTIL"] = safe_float(data["Utilization"])
            data["AVAIL"] = safe_float(data["Availability"])
            data["PROD"] = safe_float(data["Productivity"])
            data["QUAL"] = safe_float(data["Quality"])
            data["OEE"] = safe_float(data["OEE"])
            data["run_time"] = safe_float(data["Run_Time"])
            data["unscheduled_power_off_time"] = safe_float(data["unscheduled_power_off_time"])
            data["scheduled_power_off_time"] = safe_float(data["scheduled_power_off_time"])
            data["Shift_Name"] = r.get("Shift_Name")
            data["MS"] = int(r.get("MS") or 0)
            data["Total_Parts"] = safe_float(r.get("Total_Parts") or 0)
            data["Total_run_time"] = safe_float(r.get("Total_Runtime") or 0)
            data["Total_scheduled_power_off_time"] = safe_float(r.get("Total_scheduled_power_off_time") or 0)
            data["Total_unscheduled_power_off_time"] = safe_float(r.get("Total_unscheduled_power_off_time") or 0)
            data["Total_PROD"] = safe_float(r.get("Total_Productivity") or 0)
            data["Total_AVAIL"] = safe_float(r.get("Total_Availability") or 0)
            data["Total_UTIL"] = safe_float(r.get("Total_Utilization") or 0)
            data["Total_OEE"] = safe_float(r.get("Total_OEE") or 0)
            data["Total_QUAL"] = safe_float(r.get("Total_Quality") or 0)
            data["Total_PPH_AVG"] = safe_float(r.get("Total_PPH_AVG") or 0)
            data["Total_EPH_AVG"] = float(r.get("Total_EPH_AVG") or 0)
            data["time"] = int(datetime.now(pytz.UTC).timestamp() * 1e9)
            data["read_time"] = datetime.now(IST).isoformat()
            combined_data = {**data, **data_HRP}
            await data_queue.put(combined_data)
        except Exception as e:
            print(f"Error fetching redis data: {e}")
            await asyncio.sleep(2)
            r = get_redis_client()
        await asyncio.sleep(60)

async def is_ip_pinging(ip_address: str) -> bool:
    """Check if the IP address is reachable by pinging every minute."""
    try:
        # Run the ping command (with -c 1 for 1 packet) and capture the output
        response = await asyncio.to_thread(subprocess.run,
                                            ["ping", "-c", "1", ip_address],
                                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)

        # If response return code is 0, that means the ping was successful
        if response.returncode == 0:
            #print("pinging..........")
            #logging.info(f"Pinging..........")
            return True  # IP is reachable
        else:
            return False  # IP is not reachable
    except Exception as e:
        print(f"Error while pinging {ip_address}: {e}")
        logging.error(f"error...")
        return False

async def flush_queue_to_influxdb():
    # write_api = client.write_api(write_options=ASYNCHRONOUS)
    global data_queue, write_api_local, write_api_remote

    items_to_flush = []
    while not data_queue.empty():
        items_to_flush.append(await data_queue.get())

    if not items_to_flush:
        return

    for values in items_to_flush:
        point = Point("opsight")
        point.tag("Machine_Name", "PS5")
        for key, value in values.items():
            if isinstance(value, (int, float)):
                point.field(key, float(value))  # Always cast to float
            elif isinstance(value, bool):
                point.field(key, value)
            elif isinstance(value, str):
                point.field(key, value)
            elif isinstance(value, list):
                for i, v in enumerate(value):
                    if isinstance(v, (int, float)):
                        point.field(f"{key}{i}", float(v))
                    else:
                        point.field(f"{key}{i}", v)  # fall back to original type
        point.time(values["time"], write_precision=WritePrecision.NS)
        Shift_Name = r.get("Shift_Name")
        if await is_ip_pinging(IP):
            logging.info(f"[InfluxDB] IP {IP} is reachable, proceeding to write data to direct Remote instance.")
            # Write to remote InfluxDB
            write_api_remote.write(bucket=Shift_Name, record=point)
            write_api_remote.write(bucket="Today", record=point)
            write_api_remote.flush()
        # Try writing both records
        else:
            logging.info(f"[InfluxDB] IP {IP} is not reachable, writing to local InfluxDB.")
            # Write to local InfluxDB
            write_api_local.write(bucket=Shift_Name, record=point)
            write_api_local.write(bucket="Today", record=point)
            write_api_local.flush()
    try:
        write_api_remote.flush()
        write_api_local.flush()
        print(f"InfluxDB: Data written successfully at {datetime.utcnow().isoformat()}Z")
    except Exception as e:
        print(f"InfluxDB: Error flushing data: {e}")

# Periodically flush the queue every second
async def periodic_flusher():
    while True:
        await flush_queue_to_influxdb()
        await asyncio.sleep(10)

# Graceful shutdown on Ctrl+C
def handle_sigint():
    loop = asyncio.get_event_loop()
    loop.create_task(graceful_shutdown())

async def graceful_shutdown():
    try:
        # Flush write API properly (this is not async)
        write_api_remote.flush()
        write_api_local.flush()
        print("InfluxDB Write API flushed. Exiting now.")
    except Exception as e:
        print(f"Error flushing InfluxDB Write API: {e}")
    finally:
        loop = asyncio.get_running_loop()
        loop.stop()


def start_replication():
    """Setup replication from local InfluxDB to cloud InfluxDB using InfluxDB API."""
    base_url = "http://localhost:8086/api/v2/"
    token = os.getenv("TOKEN_LOCAL")
    headers = {
        "Authorization": f"Token {token}",
        "Content-Type": "application/json"
    }

    # Create remote connection body
    name = str("abc"+str(os.getenv("DB_LOCAL"))+str(os.getenv("DB_LIVE"))+str(os.getenv("local_BucketID"))+str(os.getenv("remote_BucketID"))+str(os.getenv("HOST_LIVE"))+str(os.getenv("remote_OrgID"))+str(os.getenv("TOKEN_LIVE")))
    remote_body = {
        "allowInsecureTLS": False,
        "description": "Example remote description",
        "name":  name, #random_name(),
        "orgID": os.getenv("local_OrgID"),  # Local organization ID
        "remoteAPIToken": os.getenv("TOKEN_LIVE"),
        "remoteOrgID": os.getenv("remote_OrgID"),
        "remoteURL": os.getenv("HOST_LIVE")
    }

    # Send request to create remote
    try:
        response = requests.post(f"{base_url}remotes", headers=headers, json=remote_body)
        response.raise_for_status()
        remote_response = response.json()
        print(f"Remote created: {remote_response}")

        # Create replication body
        replication_body = {
            "name": name,
            "orgID": os.getenv("local_OrgID"),  # Local organization ID
            "remoteID": remote_response['id'],
            "localBucketID": os.getenv("local_BucketID"),
            "remoteBucketID": os.getenv("remote_BucketID")
        }

        # Send request to create replication
        response = requests.post(f"{base_url}replications", headers=headers, json=replication_body)
        response.raise_for_status()
        print(f"Replication setup response: {response.json()}")
    except requests.exceptions.RequestException as e:
        print(f"Error setting up replication: {e}")


##local influxdb client
client_local = InfluxDBClient(
    url=os.getenv("HOST_LOCAL"),
    token=os.getenv("TOKEN_LOCAL"),
    org=os.getenv("ORG_LOCAL")
)
write_api_local = client_local.write_api(write_options=ASYNCHRONOUS)

# remote influxdb client
client_remote = InfluxDBClient(
    url=os.getenv("HOST_LIVE"),
    token=os.getenv("TOKEN_LIVE"),
    org=os.getenv("ORG_LIVE")
)
write_api_remote = client_remote.write_api(write_options=ASYNCHRONOUS)
# Main
async def main():
    start_replication()
    modbus = ModbusConnector("192.168.3.250", port=502, unit_id=1)
    await modbus.connect()
    # Launch background task to auto-reconnect
    asyncio.create_task(modbus.ensure_connection())
    if client_local or client_remote:
        await asyncio.gather(
            read_x_series(modbus.client),
            read_y_series(modbus.client),
            read_d_series(modbus.client),
            read_m_series(modbus.client),
            fetch_and_send(),
            periodic_flusher()
        )

if __name__ == "__main__":
    asyncio.run(main())