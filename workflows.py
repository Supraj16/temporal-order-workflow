from datetime import timedelta
from typing import Dict, Any, Optional
from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from activities import (
        act_order_received,
        act_order_validated,
        act_payment_charged,
        act_package_prepared,
        act_carrier_dispatched,
    )

@workflow.defn
class ShippingWorkflow:
    @workflow.run
    async def run(self, order: Dict[str, Any]) -> str:
        retry_policy = RetryPolicy(
            initial_interval=timedelta(milliseconds=100),
            maximum_interval=timedelta(seconds=1),
            maximum_attempts=5,
        )
        
        await workflow.execute_activity(
            act_package_prepared,
            order,
            start_to_close_timeout=timedelta(seconds=2),
            retry_policy=retry_policy,
        )
        
        await workflow.execute_activity(
            act_carrier_dispatched,
            order,
            start_to_close_timeout=timedelta(seconds=2),
            retry_policy=retry_policy,
        )
        return "Shipping Complete"

@workflow.defn
class OrderWorkflow:
    def __init__(self):
        self.cancelled = False
        self.manual_approved = False
        self.new_address: Optional[Dict[str, Any]] = None
        self.current_step = "Initialized"

    @workflow.signal
    def CancelOrder(self):
        self.cancelled = True

    @workflow.signal
    def UpdateAddress(self, address: Dict[str, Any]):
        self.new_address = address

    @workflow.signal
    def ApproveOrder(self):
        self.manual_approved = True

    @workflow.query
    def status(self) -> str:
        return self.current_step

    @workflow.run
    async def run(self, data: Dict[str, Any]) -> str:
        order_id = data["order_id"]
        payment_id = data["payment_id"]
        
        retry_policy = RetryPolicy(
            initial_interval=timedelta(milliseconds=100),
            maximum_interval=timedelta(seconds=1),
            maximum_attempts=5,
        )

        # 1. Receive Order
        self.current_step = "ReceiveOrder"
        order = await workflow.execute_activity(
            act_order_received, order_id, 
            start_to_close_timeout=timedelta(seconds=2), 
            retry_policy=retry_policy
        )

        if self.cancelled:
            self.current_step = "Cancelled"
            return "Order Cancelled"

        # 2. Validate Order
        self.current_step = "ValidateOrder"
        await workflow.execute_activity(
            act_order_validated, order, 
            start_to_close_timeout=timedelta(seconds=2), 
            retry_policy=retry_policy
        )

        # 3. Manual Review Timer / Signal Gate
        self.current_step = "ManualReview"
        try:
            await workflow.wait_condition(lambda: self.manual_approved or self.cancelled, timeout=timedelta(seconds=60))
        except TimeoutError:
            # Fallback auto-approve if no manual signal arrives within 60s
            pass

        if self.cancelled:
            self.current_step = "Cancelled"
            return "Order Cancelled"

        if self.new_address:
            order["address"] = self.new_address

        # 4. Charge Payment
        self.current_step = "ChargePayment"
        await workflow.execute_activity(
            act_payment_charged, {"order": order, "payment_id": payment_id},
            start_to_close_timeout=timedelta(seconds=2),
            retry_policy=retry_policy
        )

        if self.cancelled:
            self.current_step = "Cancelled"
            return "Order Cancelled"

        # 5. Child Workflow: Shipping Workflow on separate task queue
        self.current_step = "ShippingWorkflow"
        shipping_success = False
        
        while not shipping_success:
            try:
                await workflow.execute_child_workflow(
                    ShippingWorkflow.run,
                    order,
                    task_queue="shipping-tq",
                    execution_timeout=timedelta(seconds=6),
                )
                shipping_success = True
            except Exception:
                if self.cancelled:
                    return "Cancelled during shipping"
                await workflow.sleep(timedelta(seconds=1))

        self.current_step = "Completed"
        return "Order Lifecycle Completed Successfully"