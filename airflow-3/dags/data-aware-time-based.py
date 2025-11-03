from airflow.sdk import Asset, dag
from airflow.timetables.assets import AssetOrTimeSchedule
from airflow.timetables.trigger import CronTriggerTimetable
from pendulum import datetime


@dag(
    start_date=datetime(2025, 11, 3),
    schedule=AssetOrTimeSchedule(
        # Provides the CronTriggerTimetable to the timetable argument.
        timetable=CronTriggerTimetable("0 0 * * *", timezone="UTC"),  
        assets=(Asset("a") & Asset("b")) # Provides a conditional asset 
                                         # expression to the assets argument. 
    )
)