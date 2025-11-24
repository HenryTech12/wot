import os
import asyncio
import json
from typing import Dict, Set, Any
from dataclasses import dataclass, field

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel
import httpx
from dotenv import load_dotenv

load_dotenv()

SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_KEY = os.getenv("SUPABASE_KEY")
SUPABASE_ORDERS_TABLE = os.getenv("SUPABASE_ORDERS_TABLE", "orders")
NESTJS_BASE_URL = os.getenv("NESTJS_BASE_URL")
NESTJS_INTERNAL_TOKEN = os.getenv("NESTJS_INTERNAL_TOKEN")
WS_PORT = int(os.getenv("WS_PORT", "8080"))

if not (SUPABASE_URL and SUPABASE_KEY and NESTJS_BASE_URL and NESTJS_INTERNAL_TOKEN):
    raise RuntimeError("Missing required environment variables. See .env.example")

app = FastAPI(title="WOT Service B - WebSocket Geo Engine")


@dataclass
class ConnectionWrapper:
    websocket: WebSocket
    role: str  # "RIDER" or "CUSTOMER"


@dataclass
class OrderSubscription:
    order_id: str
    riders: Set[ConnectionWrapper] = field(default_factory=set)
    customers: Set[ConnectionWrapper] = field(default_factory=set)


# key: order_id -> OrderSubscription
order_subscriptions: Dict[str, OrderSubscription] = {}

# map websocket -> order_id for quick removal (store by id(websocket) as key)
ws_to_order: Dict[int, str] = {}

# HTTP client for Supabase and NestJS (single client reused)
http_client = httpx.AsyncClient(timeout=10.0)


# Pydantic models for incoming messages
class PingMessage(BaseModel):
    type: str
    lat: float
    lng: float
    heading: int | None = None
    # any additional rider telemetry can be accepted


class StatusUpdateMessage(BaseModel):
    type: str
    status: str


async def validate_token_to_order(token: str) -> str | None:
    """
    Validate token against Supabase orders table.
    Returns order_id (uuid string) if valid, else None.

    We query for rider_token OR customer_token matching token.
    """
    url = f"{SUPABASE_URL}/rest/v1/{SUPABASE_ORDERS_TABLE}"
    # supabase PostgREST expects Accept: application/vnd.pgrst.object+json if single, or plain json
    headers = {
        "apikey": SUPABASE_KEY,
        "Authorization": f"Bearer {SUPABASE_KEY}",
        "Accept": "application/json"
    }
    # query: ?select=id&or=(rider_token.eq.{token},customer_token.eq.{token})&limit=1
    params = {
        "select": "id",
        "or": f"(rider_token.eq.{token},customer_token.eq.{token})",
        "limit": "1"
    }
    try:
        r = await http_client.get(url, headers=headers, params=params)
        r.raise_for_status()
        data = r.json()
        if isinstance(data, list) and len(data) > 0:
            return data[0]["id"]
        return None
    except httpx.HTTPError:
        return None


async def call_nestjs_patch_status(order_id: str, new_status: str) -> httpx.Response:
    """
    Call the NestJS API to update order status.
    Expecting endpoint: PATCH /orders/:id/status
    Body: {"status": new_status}
    Authorization: Bearer NESTJS_INTERNAL_TOKEN
    """
    url = f"{NESTJS_BASE_URL}/orders/{order_id}/status"
    headers = {
        "Authorization": f"Bearer {NESTJS_INTERNAL_TOKEN}",
        "Content-Type": "application/json"
    }
    payload = {"status": new_status}
    resp = await http_client.patch(url, headers=headers, json=payload)
    resp.raise_for_status()
    return resp


async def broadcast_to_customers(order_id: str, message: dict):
    sub = order_subscriptions.get(order_id)
    if not sub:
        return
    coros = []
    for conn in list(sub.customers):
        try:
            coros.append(conn.websocket.send_text(json.dumps(message)))
        except Exception:
            # ignore here; cleanup happens on disconnect
            pass
    if coros:
        await asyncio.gather(*coros, return_exceptions=True)


async def broadcast_to_all(order_id: str, message: dict):
    sub = order_subscriptions.get(order_id)
    if not sub:
        return
    coros = []
    for conn in list(sub.customers) + list(sub.riders):
        try:
            coros.append(conn.websocket.send_text(json.dumps(message)))
        except Exception:
            pass
    if coros:
        await asyncio.gather(*coros, return_exceptions=True)


def add_connection(order_id: str, wrapper: ConnectionWrapper):
    sub = order_subscriptions.get(order_id)
    if not sub:
        sub = OrderSubscription(order_id=order_id)
        order_subscriptions[order_id] = sub
    if wrapper.role == "RIDER":
        sub.riders.add(wrapper)
    else:
        sub.customers.add(wrapper)


def remove_connection(order_id: str, wrapper: ConnectionWrapper):
    sub = order_subscriptions.get(order_id)
    if not sub:
        return
    if wrapper.role == "RIDER":
        sub.riders.discard(wrapper)
    else:
        sub.customers.discard(wrapper)
    # cleanup empty subscription
    if not sub.riders and not sub.customers:
        order_subscriptions.pop(order_id, None)


@app.get("/health")
async def health():
    return JSONResponse({"status": "ok"})


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket, token: str = Query(...), role: str = Query(...)):
    """
    WebSocket handshake:
    /ws?token={rider_token_or_customer_token}&role={RIDER|CUSTOMER}
    """
    role = role.upper()
    if role not in ("RIDER", "CUSTOMER"):
        await websocket.close(code=1008)
        return

    await websocket.accept()
    # 1. Validate token
    order_id = await validate_token_to_order(token)
    if not order_id:
        # invalid token - send error then close
        await websocket.send_text(json.dumps({"type": "ERROR", "message": "Invalid token"}))
        await websocket.close(code=1008)
        return

    wrapper = ConnectionWrapper(websocket=websocket, role=role)
    add_connection(order_id, wrapper)
    ws_to_order[id(websocket)] = order_id

    try:
        # notify other party of connect (optional)
        await broadcast_to_all(order_id, {"type": "INFO", "message": f"{role} connected"})
        while True:
            text = await websocket.receive_text()
            try:
                payload = json.loads(text)
            except json.JSONDecodeError:
                await websocket.send_text(json.dumps({"type": "ERROR", "message": "invalid json"}))
                continue

            msg_type = payload.get("type")
            if msg_type == "PING" and role == "RIDER":
                # validate shape (could be more strict)
                try:
                    ping = PingMessage(**payload)
                except Exception as e:
                    await websocket.send_text(json.dumps({"type": "ERROR", "message": f"invalid PING payload: {e}"}))
                    continue

                # Broadcast exact payload to all customers
                await broadcast_to_customers(order_id, ping.dict())

            elif msg_type == "STATUS_UPDATE" and role == "RIDER":
                try:
                    status_msg = StatusUpdateMessage(**payload)
                except Exception as e:
                    await websocket.send_text(json.dumps({"type": "ERROR", "message": f"invalid STATUS_UPDATE payload: {e}"}))
                    continue

                # 1) Call NestJS to persist the state change
                try:
                    resp = await call_nestjs_patch_status(order_id, status_msg.status)
                except httpx.HTTPError as e:
                    # report failure to rider; do NOT close connection by default
                    await websocket.send_text(json.dumps({"type": "ERROR", "message": f"failed to update status: {str(e)}"}))
                    continue

                # 2) broadcast status update to customers (and riders)
                await broadcast_to_all(order_id, {"type": "STATUS_UPDATE", "status": status_msg.status})

            else:
                # Accept a few internal/info messages; otherwise ignore
                await websocket.send_text(json.dumps({"type": "ERROR", "message": "unsupported message or wrong role"}))

    except WebSocketDisconnect:
        # cleanup
        remove_connection(ws_to_order.get(id(websocket), ""), wrapper)
        ws_to_order.pop(id(websocket), None)
        # optionally announce disconnection
        if order_id:
            await broadcast_to_all(order_id, {"type": "INFO", "message": f"{role} disconnected"})


# graceful shutdown to close httpx client
@app.on_event("shutdown")
async def shutdown_event():
    await http_client.aclose()
