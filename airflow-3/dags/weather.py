import os
from pendulum import datetime, duration
from airflow.sdk import Asset, dag, task

# ---------------------------------------------------------------------
# ENVIRONMENT VARIABLES
# ---------------------------------------------------------------------
OBJECT_STORAGE_SYSTEM = os.getenv("OBJECT_STORAGE_SYSTEM", default="file")
OBJECT_STORAGE_CONN_ID = os.getenv("OBJECT_STORAGE_CONN_ID", default=None)

OBJECT_STORAGE_PATH_NEWSLETTER = os.getenv(
    "OBJECT_STORAGE_PATH_NEWSLETTER",
    default="/usr/local/airflow/include/newsletter/",
)
OBJECT_STORAGE_PATH_USER_INFO = os.getenv(
    "OBJECT_STORAGE_PATH_USER_INFO",
    default="/usr/local/airflow/include/user_data/",
)

# ---------------------------------------------------------------------
# DAG DEFINITION
# ---------------------------------------------------------------------
@dag(
    start_date=datetime(2025, 10, 30),
    schedule=[Asset("formatted_newsletter")],
    default_args={   # Default_args contains arguments applied to all tasks in a dag. 
        "retries": 1,   # Gives each task in this dag two retries if it fails. 
        "retry_delay": duration(minutes=3),  # Instructs each task to wait 3 minutes between retries. 
        },
)
def personalize_newsletter():
    # -------------------------------------------------------------
    # TASK 1: GET USER INFO
    # -------------------------------------------------------------
    @task(
        retries = 4
        )
    def _get_user_info() -> list[dict]:
        import json
        from airflow.sdk import ObjectStoragePath

        object_storage_path = ObjectStoragePath(
            f"{OBJECT_STORAGE_SYSTEM}://{OBJECT_STORAGE_PATH_USER_INFO}",
            conn_id=OBJECT_STORAGE_CONN_ID,
        )

        user_info = []
        for file in object_storage_path.iterdir():
            if file.is_file() and file.suffix == ".json":
                bytes_data = file.read_block(offset=0, length=None)
                user_info.append(json.loads(bytes_data))

        return user_info

    users_info = _get_user_info()

    # -------------------------------------------------------------
    # SUPPORTING FUNCTION (not a task)
    # -------------------------------------------------------------
    def _get_lat_long(location):
        import time
        from geopy.geocoders import Nominatim

        time.sleep(2)
        geolocator = Nominatim(user_agent="MyApp/1.0 (yassefa20@gmail.com)")
        location = geolocator.geocode(location)

        return float(location.latitude), float(location.longitude)

    # -------------------------------------------------------------
    # TASK 2: GET WEATHER INFO
    # -------------------------------------------------------------
    @task(max_active_tis_per_dag=1, retries=4)
    def get_weather_info(user: dict) -> dict:
        import requests

        WEATHER_URL = (
            "https://api.open-meteo.com/v1/forecast?"
            "latitude={lat}&longitude={long}&current=temperature_2m,"
            "relative_humidity_2m,apparent_temperature"
        )

        lat, long = _get_lat_long(user["location"])
        r = requests.get(WEATHER_URL.format(lat=lat, long=long))
        user["weather"] = r.json()

        return user

    _get_weather_info = get_weather_info.expand(user=users_info)

    # -------------------------------------------------------------
    # TASK 3: CREATE PERSONALIZED NEWSLETTER
    # -------------------------------------------------------------
    @task(outlets=[Asset("personalized_newsletter")], retries=4)
    def create_personalized_newsletter(user_info_plus_weather: list[dict], **context):
        from airflow.sdk import ObjectStoragePath

        date = context["dag_run"].run_after.strftime("%Y-%m-%d")

        for user in user_info_plus_weather:
            user_id = user["id"]
            name = user["name"]
            location = user["location"]
            actual_temp = user["weather"]["current"]["temperature_2m"]
            apparent_temp = user["weather"]["current"]["apparent_temperature"]
            rel_humidity = user["weather"]["current"]["relative_humidity_2m"]

            new_greeting = (
                f"Hi {name}!\n\nIf you venture outside right now in {location}, "
                f"you'll find the temperature to be {actual_temp}°C, "
                f"but it will feel more like {apparent_temp}°C. "
                f"The relative humidity is {rel_humidity}%."
            )

            object_storage_path = ObjectStoragePath(
                f"{OBJECT_STORAGE_SYSTEM}://{OBJECT_STORAGE_PATH_NEWSLETTER}",
                conn_id=OBJECT_STORAGE_CONN_ID,
            )

            daily_newsletter_path = object_storage_path / f"{date}_newsletter.txt"
            generic_content = daily_newsletter_path.read_text()

            personalized_content = generic_content.replace(
                "Hello Cosmic Traveler,", new_greeting
            )

            personalized_newsletter_path = (
                object_storage_path / f"{date}_newsletter_{user_id}.txt"
            )

            personalized_newsletter_path.write_text(personalized_content)

    create_personalized_newsletter(_get_weather_info)


personalize_newsletter()

from airflow.sdk import dag, task, chain
from airflow.providers.standard.operators.empty import (EmptyOperator,)


@dag
def dependency_syntax():
    @task
    def my_task_1():
        print(10.0/0) # This will raise an exception.

    _my_task_1 = my_task_1()

    @task
    def my_task_2():
        pass

    _my_task_2 = my_task_2()

    # Traditional operators need an explicit task_id.

    my_task_3 = EmptyOperator(task_id="my_task_3")
    my_task_4 = EmptyOperator(task_id="my_task_4")

    # Sets explicit dependencies 
    chain(
        _my_task_1,
        [_my_task_2, my_task_3],
        my_task_4,
    )
    chain(_my_task_1, my_task_4)

dependency_syntax()

