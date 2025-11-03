from airflow.sdk import Asset, dag, task


@dag
def simple_asset_schedule_upstream():
    @task(outlets=[Asset("simple_asset")])  # Updates the asset
    def my_producer_task():
        pass

    my_producer_task()

simple_asset_schedule_upstream()

@dag(
    schedule=[Asset("simple_asset")]   # Runs as soon as the asset is updated
)
def simple_asset_schedule_downstream():
    @task()
    def my_consumer_task():
        pass

    my_consumer_task()

simple_asset_schedule_downstream()



# Often, a dag depends on more than one asset being updated. In these cases, 
# you can use the conditional operators & (AND) and | (OR) 
# to create a conditional asset schedule.
# 
# The following listing shows a dag that is 
# scheduled to run as soon as the asset a & either asset b or c have been updated.  

from airflow.sdk import Asset, dag 
from pendulum import datetime


@dag(
    start_date=datetime(2025, 11, 3),
    schedule=(
        Asset("a") & (              # Schedule based on Asset("a") being updated AND. 
            Asset("b") | Asset("c") # on Asset("b") OR Asset("c") having recevied an update.
    )
  )
)