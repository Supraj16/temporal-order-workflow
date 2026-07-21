import asyncio
import random
from typing import Dict, Any
from temporalio import activity
from database import AsyncSessionLocal
from models import OrderModel, PaymentModel, EventModel
import uuid

async def flaky_call() -> None:
    pass

@activity.defn
async def act_order_received(order_id: str) -> Dict[str, Any]:
    await flaky_call()
    async with AsyncSessionLocal() as session:
        db_order = OrderModel(id=order_id, state="RECEIVED", address_json={"city": "Initial City"})
        session.add(db_order)
        session.add(EventModel(id=str(uuid.uuid4()), order_id=order_id, type="ORDER_RECEIVED", payload_json={}))
        await session.commit()
    return {"order_id": order_id, "items": [{"sku": "ABC", "qty": 1}]}

@activity.defn
async def act_order_validated(order: Dict[str, Any]) -> bool:
    await flaky_call()
    order_id = order["order_id"]
    async with AsyncSessionLocal() as session:
        db_order = await session.get(OrderModel, order_id)
        if db_order:
            db_order.state = "VALIDATED"
            session.add(EventModel(id=str(uuid.uuid4()), order_id=order_id, type="ORDER_VALIDATED", payload_json={}))
            await session.commit()
            
    if not order.get("items"):
        raise ValueError("No items to validate")
    return True

@activity.defn
async def act_payment_charged(data: Dict[str, Any]) -> Dict[str, Any]:
    """Charge payment with idempotency handling via payment_id."""
    order = data["order"]
    payment_id = data["payment_id"]
    await flaky_call()
    
    order_id = order.get("order_id")
    amount = sum(i.get("qty", 1) for i in order.get("items", []))
    
    async with AsyncSessionLocal() as session:
        # Idempotency check: see if payment_id already exists
        existing = await session.get(PaymentModel, payment_id)
        if not existing:
            payment = PaymentModel(payment_id=payment_id, order_id=order_id, status="charged", amount=amount)
            session.add(payment)
            
            db_order = await session.get(OrderModel, order_id)
            if db_order:
                db_order.state = "PAID"
                
            session.add(EventModel(id=str(uuid.uuid4()), order_id=order_id, type="PAYMENT_CHARGED", payload_json={"amount": amount}))
            await session.commit()
            
    return {"status": "charged", "amount": amount}

@activity.defn
async def act_package_prepared(order: Dict[str, Any]) -> str:
    await flaky_call()
    order_id = order["order_id"]
    async with AsyncSessionLocal() as session:
        db_order = await session.get(OrderModel, order_id)
        if db_order:
            db_order.state = "PREPARING_PACKAGE"
            await session.commit()
    return "Package ready"

@activity.defn
async def act_carrier_dispatched(order: Dict[str, Any]) -> str:
    await flaky_call()
    order_id = order["order_id"]
    async with AsyncSessionLocal() as session:
        db_order = await session.get(OrderModel, order_id)
        if db_order:
            db_order.state = "DISPATCHED"
            session.add(EventModel(id=str(uuid.uuid4()), order_id=order_id, type="CARRIER_DISPATCHED", payload_json={}))
            await session.commit()
    return "Dispatched"