import redis #type:ignore
from datetime import datetime
import asyncio
import subprocess
import logging
import os
import time
import json
from dotenv import load_dotenv #type:ignore
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
load_dotenv()
Machine_Name = os.getenv("Machine_Name")
PLC_IP = os.getenv("PLC_IP")

redis_client = redis.Redis(host='localhost', port=6379, decode_responses=True)
interval_lock = asyncio.Lock()
time_format = "%H:%M"
# Global variable to hold the result
scheduledIntervals = []

async def Fetch_Break_Timing():
    global scheduledIntervals

    while True:
        try:
            # Fetch both keys in parallel (non-blocking)
            production_raw, break_raw = await asyncio.gather(
                asyncio.to_thread(redis_client.get, 'Production_Break'),
                asyncio.to_thread(redis_client.get, 'Break_Interval')
            )

            # If both are missing, skip
            if not production_raw and not break_raw:
                print("No break data found in Redis.")
                await asyncio.sleep(60)
                continue

            combined = []

            for raw in [production_raw, break_raw]:
                if raw:
                    try:
                        parsed = json.loads(raw)
                        for entry in parsed:
                            entry['start'] = await time_to_minutes(datetime.strptime(entry['start'], time_format).time())
                            entry['end'] = await time_to_minutes(datetime.strptime(entry['end'], time_format).time())
                            combined.append(entry)
                    except Exception as parse_err:
                        print(f"Error parsing entry: {parse_err}")

            async with interval_lock:
                scheduledIntervals = combined
                print(f"[{datetime.now()}] Updated scheduledIntervals with {len(combined)} entries.")

        except Exception as e:
            print(f"[{datetime.now()}] Error in Fetch_Scheduled_Break_Timing: {e}")

        await asyncio.sleep(60)

# Function to convert time to minutes
async def time_to_minutes(t):
    return t.hour * 60 + t.minute


async def check_scheduled_breaks(current_time,scheduledIntervals):
    return any(interval['start'] <= current_time <= interval['end'] for interval in scheduledIntervals)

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

async def calculate_runtime():
    r = redis.Redis(host='localhost', port=6379, decode_responses=True)
    while True:
        try:
            Tube_Light = int(r.get(f"{Machine_Name}Tube_Light") or 0)
            Control_On = int(r.get(f"{Machine_Name}Control_On") or 0)
            now = datetime.now()
            current_time = now.hour * 60 + now.minute  # Current time in minutes
            timestamp = now.strftime("%Y-%m-%d %H:%M:%S")

            pinging = await is_ip_pinging()

            if pinging and Tube_Light ==1 and Control_On ==1:
                r.incr(f"{Machine_Name}Run_Time")
                r.set("MS",int(2))
                logging.info(f"[{timestamp}] Tube_Light: 1 | Control_On: 1 | Run_Time Increased: {r.get(f'{Machine_Name}Run_Time')}")
            else:
                r.set("MS",int(1))
                if await check_scheduled_breaks(current_time, scheduledIntervals):
                    r.incr(f"{Machine_Name}scheduled_power_off_time")
                    logging.info(f"[{timestamp}] Scheduled break | scheduled_power_off_time: {r.get(f'{Machine_Name}scheduled_power_off_time')}")
                else:
                    r.incr(f"{Machine_Name}unscheduled_power_off_time")
                    logging.info(f"[{timestamp}] Unscheduled break | unscheduled_power_off_time: {r.get(f'{Machine_Name}unscheduled_power_off_time')}")
        except redis.exceptions.BusyLoadingError:
            print("[REDIS] Redis is still loading, retrying in 2 seconds...")
            await asyncio.sleep(2)
            r = get_redis_client()
            continue
        except redis.exceptions.RedisError as e:
            print(f"[REDIS ERROR] {e}. Attempting reconnect...")
            r = get_redis_client()
            continue
        except Exception as e:
            logging.error(f"[RUNTIME LOOP ERROR] {e}", exc_info=True)
            await asyncio.sleep(5)
        await asyncio.sleep(60)


async def is_ip_pinging(ip_address=PLC_IP):
    """Check if the IP address is reachable by pinging every minute."""
    try:
        # Run the ping command (with -c 1 for 1 packet) and capture the output
        response = await asyncio.to_thread(subprocess.run,
                                            ["ping", "-c", "1", ip_address],
                                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)

        # If response return code is 0, that means the ping was successful
        if response.returncode == 0:
            logging.info(f"Pinging..........")
            return True  # IP is reachable
        else:
            return False  # IP is not reachable
    except Exception as e:
        print(f"Error while pinging {ip_address}: {e}")
        logging.error(f"error...")
        return False

async def calculate_cycle_count():
    r = redis.Redis(host='localhost', port=6379, decode_responses=True)

    last_sensor_value = int(r.get(f"{Machine_Name}Conveyor_Stop_Sensor") or 1)
    Conveyor_stop_time = int(r.get(f"{Machine_Name}Conveyor_Stop_Time") or 0)
    Conveyor_start_time = int(r.get(f"{Machine_Name}Conveyor_Start_Time") or 0)

    logging.info(f"Function started: Initial Conveyor_stop_time: {Conveyor_stop_time}, Conveyor_start_time: {Conveyor_start_time}")

    while True:
        try:
            await asyncio.sleep(1)

            Control_On = int(r.get(f"{Machine_Name}Control_On") or 0)
            Conveyor_Stop_Sensor = int(r.get(f"{Machine_Name}Conveyor_Stop_Sensor") or 0)
            pinging = await is_ip_pinging()
            now = datetime.now()
            timestamp = now.strftime("%Y-%m-%d %H:%M:%S")

            logging.info(f"[{timestamp}] Control_On: {Control_On}, Conveyor_Stop_Sensor: {Conveyor_Stop_Sensor}")

            if pinging and Control_On == 1:
                # Detect rising edge: 0 → 1
                if last_sensor_value == 0 and Conveyor_Stop_Sensor == 1:
                    Conveyor_stop_time = int(r.get(f"{Machine_Name}Conveyor_Stop_Time") or 0)
                    Conveyor_start_time = int(r.get(f"{Machine_Name}Conveyor_Start_Time") or 0)

                    if Conveyor_stop_time > 600 and Conveyor_start_time > 30:
                        # Valid cycle detected
                        logging.info(f"[{timestamp}] VALID CYCLE DETECTED → StopTime: {Conveyor_stop_time}s, StartTime: {Conveyor_start_time}s")
                        r.incr(f"{Machine_Name}Cycle_Count")
                        cycle_time = Conveyor_stop_time + 120
                        r.set(f"{Machine_Name}Cycle_Time", cycle_time)

                        #Add cycle_time to Redis list (max length 10) to calculate average later for productivity
                        r.lpush(f"{Machine_Name}Cycle_Times", cycle_time)
                        r.ltrim(f"{Machine_Name}Cycle_Times", 0, 9)
                        logging.info(f"[{timestamp}] Cycle_Count incremented. Cycle_Time set to {cycle_time}s")

                        # Reset timers only AFTER validation
                        r.set(f"{Machine_Name}Conveyor_Stop_Time", 0)
                        r.set(f"{Machine_Name}Conveyor_Start_Time", 0)
                        Conveyor_stop_time = 0
                        Conveyor_start_time = 0
                        logging.info(f"[{timestamp}] Resetting Conveyor_Stop_Time and Conveyor_Start_Time to 0")
                    else:
                        # Invalid cycle detected
                        logging.info(f"[{timestamp}] INVALID CYCLE DETECTED → StopTime: {Conveyor_stop_time}s, StartTime: {Conveyor_start_time}s")
                        # skip incrementing Cycle_Count


                if Conveyor_Stop_Sensor == 1:
                    # Sensor ON
                    Conveyor_start_time = 0
                    r.set(f"{Machine_Name}Conveyor_Start_Time", 0)
                    Conveyor_stop_time += 1
                    r.incr(f"{Machine_Name}Conveyor_Stop_Time")
                    logging.info(f"[{timestamp}] Conveyor_Stop_Sensor = 1 → Stop_Time = {Conveyor_stop_time}s")

                elif Conveyor_Stop_Sensor == 0:
                    # Sensor OFF
                    Conveyor_start_time += 1
                    r.incr(f"{Machine_Name}Conveyor_Start_Time")
                    # r.set(f"{Machine_Name}Conveyor_Start_Time", Conveyor_start_time)
                    logging.info(f"[{timestamp}] Conveyor_Stop_Sensor = 0 → Start_Time = {Conveyor_start_time}s")

                last_sensor_value = Conveyor_Stop_Sensor

        except redis.exceptions.BusyLoadingError:
            print("[REDIS] Redis is still loading, retrying in 2 seconds...")
            await asyncio.sleep(2)
            r = get_redis_client()
            continue
        except redis.exceptions.RedisError as e:
            print(f"[REDIS ERROR] {e}. Attempting reconnect...")
            r = get_redis_client()
            continue
        except Exception as e:
            logging.error(f"[CYCLE COUNT LOOP ERROR] {e}", exc_info=True)
            await asyncio.sleep(5)

async def main():
    global scheduledIntervals
    asyncio.create_task(Fetch_Break_Timing())
    await asyncio.gather(
        calculate_runtime(),
        calculate_cycle_count()
    )

if __name__ == "__main__":
    asyncio.run(main())