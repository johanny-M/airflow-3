from airflow.sdk import Asset, AssetWatcher, dag
from airflow.providers.common.messaging.triggers.msg_queue import (
    MessageQueueTrigger
)


trigger = MessageQueueTrigger(
    # The queue in which a message appears, triggering the dag. 
    queue=<your-queue-url>,
    # Specifies the connection ID used
    aws_conn_id=<your-aws-conn-id>,
    # Sets the wait time in between polls to 20 seconds.
    waiter_delay=20
)

my_asset = Asset(
    # Name of the asset in Airflow
    "my_queue_asset",
    watchers=[
        AssetWatcher(
            name="my_queue_watcher",
            # Provides the trigger to the AssetWatcher
            trigger=trigger
        )
    ]
)

@dag(
    schedule=[my_asset]  # Schedules the dag based on this event-driven asset.
)

def my_dag():