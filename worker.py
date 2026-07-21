import asyncio
import logging
from temporalio.client import Client
from temporalio.worker import Worker
from activities import (
    act_order_received,
    act_order_validated,
    act_payment_charged,
    act_package_prepared,
    act_carrier_dispatched,
)
from workflows import OrderWorkflow, ShippingWorkflow
from database import init_db

logging.basicConfig(level=logging.INFO)

async def main():
    # Initialize local SQLite database and tables
    await init_db()
    
    # Connect to local Temporal development server
    client = await Client.connect("localhost:7233")

    # Worker for default task queue (OrderWorkflow and main activities)
    worker_default = Worker(
        client,
        task_queue="default",
        workflows=[OrderWorkflow],
        activities=[
            act_order_received,
            act_order_validated,
            act_payment_charged,
        ],
    )

    # Isolated worker for shipping task queue (ShippingWorkflow and shipping activities)
    worker_shipping = Worker(
        client,
        task_queue="shipping-tq",
        workflows=[ShippingWorkflow],
        activities=[
            act_package_prepared,
            act_carrier_dispatched,
        ],
    )

    logging.info("Starting Temporal Workers on 'default' and 'shipping-tq' queues...")
    await asyncio.gather(
        worker_default.run(),
        worker_shipping.run(),
    )

if __name__ == "__main__":
    asyncio.run(main())