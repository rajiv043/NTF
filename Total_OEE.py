import redis  # type: ignore
import asyncio
from datetime import datetime
import logging
import pytz
from dotenv import load_dotenv
import os
load_dotenv()
Machine_Name = os.getenv("Machine_Name", "")

IST = pytz.timezone("Asia/Kolkata")

async def cal_Cumm_Production_Data():
    redis_client = redis.Redis(host='localhost', port=6379, decode_responses=True)
    Machine_Name = os.getenv("Machine_Name")
    while True:
        try:
            timestamp = datetime.now(IST)
            Shift_Name = redis_client.get("Shift_Name")
            Last_Shift_Parts = float(redis_client.get("Shift_Wise_Parts_Shift_1") or 0)
            Current_Shift_Parts = float(redis_client.get(f"{Machine_Name}Cycle_Count") or 0)
            Total_Parts = Last_Shift_Parts + Current_Shift_Parts

            Total_Runtime = float(redis_client.get("run_time_Shift_1") or 0) + float(redis_client.get(f"{Machine_Name}Run_Time") or 0)
            Total_scheduled_power_off_time = float(redis_client.get("scheduled_power_off_time_Shift_1") or 0) + float(redis_client.get(f"{Machine_Name}scheduled_power_off_time") or 0)
            Total_unscheduled_power_off_time = float(redis_client.get("unscheduled_power_off_time_Shift_1") or 0) + float(redis_client.get(f"{Machine_Name}unscheduled_power_off_time") or 0)
            # Total_Sprayed_Parts = float(redis_client.get("Sprayed_Parts_Shift_1") or 0) + float(redis_client.get("Sprayed_Parts") or 0)
            # Total_ROBO_IN_PRESS_COUNT = float(redis_client.get("ROBO_IN_PRESS_COUNT_Shift_1") or 0) + float(redis_client.get("ROBO_IN_PRESS_COUNT") or 0)
            Total_Quality = 95  # Can be dynamic if needed
            Total_ERP = sum(float(redis_client.get(f"ERP{i:02}") or 0) for i in range(24))
            Total_Productivity = 0
            if Total_Parts > 0:
                prod1 = float(redis_client.get("productivity_Shift_1") or 0)
                prod2 = float(redis_client.get(f"{Machine_Name}Productivity") or 0)
                Total_Productivity = (prod1 * Last_Shift_Parts + prod2 * Current_Shift_Parts) / Total_Parts

            if Total_Runtime + Total_scheduled_power_off_time + Total_unscheduled_power_off_time > 0:
                Total_Utilization = (Total_Runtime * 100) / (Total_Runtime + Total_scheduled_power_off_time + Total_unscheduled_power_off_time)
                Total_EPH_AVG = (Total_ERP*60)/(Total_Runtime + Total_scheduled_power_off_time + Total_unscheduled_power_off_time)
            else:
                Total_Utilization = 0

            if Total_Runtime + Total_unscheduled_power_off_time > 0:
                Total_Availability = (Total_Runtime * 100) / (Total_Runtime + Total_unscheduled_power_off_time)
            else:
                Total_Availability = 0

            Total_OEE = (Total_Productivity * Total_Availability * Total_Quality) / 10000

            if Total_Runtime + Total_scheduled_power_off_time + Total_unscheduled_power_off_time > 0:
                Total_PPH_AVG = (Total_Parts * 60) / (Total_Runtime + Total_scheduled_power_off_time + Total_unscheduled_power_off_time)
            else:
                Total_PPH_AVG = 0

            redis_client.set("Total_Parts", Total_Parts)
            redis_client.set("Total_Runtime", Total_Runtime)
            redis_client.set("Total_scheduled_power_off_time", Total_scheduled_power_off_time)
            redis_client.set("Total_unscheduled_power_off_time", Total_unscheduled_power_off_time)
            redis_client.set("Total_Productivity", Total_Productivity)
            redis_client.set("Total_Availability", Total_Availability)
            redis_client.set("Total_Utilization", Total_Utilization)
            redis_client.set("Total_Quality", Total_Quality)
            redis_client.set("Total_OEE", Total_OEE)
            redis_client.set("Total_PPH_AVG", Total_PPH_AVG)
            redis_client.set("Total_EPH_AVG",float(Total_EPH_AVG))
            # redis_client.set("Total_Sprayed_Parts", Total_Sprayed_Parts)
            # redis_client.set("Total_ROBO_IN_PRESS_COUNT",float(Total_ROBO_IN_PRESS_COUNT))

            print(Last_Shift_Parts,Current_Shift_Parts,Total_Parts,)
            logging.info(f"{timestamp} Successfully calculated cumulative data with Total OEE: {Total_OEE:.2f}")
            print(f"{timestamp} Successfully calculated cumulative data with Total OEE: {Total_OEE:.2f}")

        except Exception as e:
            logging.error(f"Error in cumulative calculation: {e}")

        await asyncio.sleep(60)

async def main():
    await cal_Cumm_Production_Data()

if __name__ == "__main__":
    asyncio.run(main())