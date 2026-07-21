from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from temporalio.client import Client
from workflows import OrderWorkflow

app = FastAPI(title="Trellis Order Control Plane")

async def get_temporal_client():
    return await Client.connect("localhost:7233")

class OrderStartRequest(BaseModel):
    payment_id: str

class AddressUpdate(BaseModel):
    city: str
    street: str

@app.post("/orders/{order_id}/start")
async def start_order(order_id: str, payload: OrderStartRequest):
    client = await get_temporal_client()
    try:
        handle = await client.start_workflow(
            OrderWorkflow.run,
            args=[{"order_id": order_id, "payment_id": payload.payment_id}],
            id=f"order-workflow-{order_id}",
            task_queue="default",
        )
        return {"status": "started", "workflow_id": handle.id, "run_id": handle.result_run_id}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))

@app.post("/orders/{order_id}/signals/cancel")
async def cancel_order(order_id: str):
    client = await get_temporal_client()
    handle = client.get_workflow_handle(f"order-workflow-{order_id}")
    await handle.signal(OrderWorkflow.CancelOrder)
    return {"status": "signal sent", "signal": "CancelOrder"}

@app.post("/orders/{order_id}/signals/approve")
async def approve_order(order_id: str):
    client = await get_temporal_client()
    handle = client.get_workflow_handle(f"order-workflow-{order_id}")
    await handle.signal(OrderWorkflow.ApproveOrder)
    return {"status": "signal sent", "signal": "ApproveOrder"}

@app.post("/orders/{order_id}/signals/address")
async def update_address(order_id: str, address: AddressUpdate):
    client = await get_temporal_client()
    handle = client.get_workflow_handle(f"order-workflow-{order_id}")
    await handle.signal(OrderWorkflow.UpdateAddress, address.model_dump())
    return {"status": "signal sent", "signal": "UpdateAddress"}

@app.get("/orders/{order_id}/status")
async def get_order_status(order_id: str):
    client = await get_temporal_client()
    handle = client.get_workflow_handle(f"order-workflow-{order_id}")
    try:
        current_step = await handle.query(OrderWorkflow.status)
        description = await handle.describe()
        return {
            "order_id": order_id,
            "current_step": current_step,
            "status": description.status.name,
            "history_length": description.history_length
        }
    except Exception as e:
        raise HTTPException(status_code=404, detail=str(e))