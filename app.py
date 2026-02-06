import asyncio
import json
import uuid
import os
from datetime import datetime
from collections import deque, defaultdict
from typing import Dict, Set, Optional, Any
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
import time

app = FastAPI(title="In-Memory Pub/Sub System")

# Global state
topics: Dict[str, Dict[str, Any]] = {}
topics_lock = asyncio.Lock()
start_time = time.time()

# Configuration (environment variables for deployability)
MAX_HISTORY_SIZE = int(os.getenv("MAX_HISTORY_SIZE", "100"))
MAX_SUBSCRIBER_QUEUE_SIZE = int(os.getenv("MAX_SUBSCRIBER_QUEUE_SIZE", "100"))
HEARTBEAT_INTERVAL = int(os.getenv("HEARTBEAT_INTERVAL", "30"))

# Models for REST API
class TopicCreate(BaseModel):
    name: str = Field(..., min_length=1)

class TopicResponse(BaseModel):
    status: str
    topic: str

class TopicInfo(BaseModel):
    name: str
    subscribers: int

class TopicsListResponse(BaseModel):
    topics: list[TopicInfo]

class HealthResponse(BaseModel):
    uptime_sec: int
    topics: int
    subscribers: int

class StatsResponse(BaseModel):
    topics: Dict[str, Dict[str, int]]


# WebSocket connection manager
class ConnectionManager:
    def __init__(self):
        # Map websocket connections by a temporary connection ID
        self.websocket_connections: Dict[str, WebSocket] = {}
        # Map client_id to websocket connection ID
        self.client_to_connection: Dict[str, str] = {}
        # Map topics to client_ids
        self.topic_subscribers: Dict[str, Set[str]] = defaultdict(set)
        # Message queues per connection
        self.subscriber_queues: Dict[str, asyncio.Queue] = {}
    
    def connect(self, websocket: WebSocket, connection_id: str):
        """Register a new WebSocket connection"""
        self.websocket_connections[connection_id] = websocket
        self.subscriber_queues[connection_id] = asyncio.Queue(maxsize=MAX_SUBSCRIBER_QUEUE_SIZE)
    
    def register_client(self, client_id: str, connection_id: str) -> bool:
        """Associate a client_id with a connection. Returns False if client_id already exists."""
        if client_id in self.client_to_connection:
            return False
        self.client_to_connection[client_id] = connection_id
        return True
    
    def disconnect(self, connection_id: str):
        """Remove a connection and clean up all associated state"""
        # Find client_id for this connection
        client_id = None
        for cid, conn_id in list(self.client_to_connection.items()):
            if conn_id == connection_id:
                client_id = cid
                break
        
        # Remove from all subscriptions
        if client_id:
            for topic_name in list(self.topic_subscribers.keys()):
                self.topic_subscribers[topic_name].discard(client_id)
            del self.client_to_connection[client_id]
        
        # Remove connection
        if connection_id in self.websocket_connections:
            del self.websocket_connections[connection_id]
        if connection_id in self.subscriber_queues:
            del self.subscriber_queues[connection_id]
    
    def subscribe_client(self, client_id: str, topic: str):
        """Subscribe a client to a topic"""
        self.topic_subscribers[topic].add(client_id)
    
    def unsubscribe_client(self, client_id: str, topic: str):
        """Unsubscribe a client from a topic"""
        self.topic_subscribers[topic].discard(client_id)
    
    def get_topic_subscribers(self, topic: str) -> Set[str]:
        """Get all client IDs subscribed to a topic - O(1) lookup"""
        return self.topic_subscribers.get(topic, set())
    
    async def send_message(self, client_id: str, message: dict):
        """Send message to a specific client"""
        connection_id = self.client_to_connection.get(client_id)
        if connection_id and connection_id in self.websocket_connections:
            try:
                websocket = self.websocket_connections[connection_id]
                await websocket.send_json(message)
            except Exception as e:
                print(f"Error sending to {client_id}: {e}")
    
    async def broadcast_to_topic(self, subscribers: Set[str], message: dict):
        """Broadcast message to a list of subscribers (lock-free)"""
        for client_id in subscribers:
            connection_id = self.client_to_connection.get(client_id)
            if connection_id:
                try:
                    queue = self.subscriber_queues.get(connection_id)
                    if queue:
                        if queue.full():
                            # Drop oldest message (backpressure policy)
                            try:
                                queue.get_nowait()
                            except asyncio.QueueEmpty:
                                pass
                        await queue.put(message)
                except Exception as e:
                    print(f"Error queuing message for {client_id}: {e}")


manager = ConnectionManager()


# Helper functions
async def create_topic(name: str) -> bool:
    """Create a new topic. Returns True if created, False if already exists."""
    async with topics_lock:
        if name in topics:
            return False
        topics[name] = {
            "history": deque(maxlen=MAX_HISTORY_SIZE),
            "message_count": 0
        }
        return True


async def delete_topic(name: str) -> bool:
    """Delete a topic and notify subscribers. Returns True if deleted, False if not found."""
    # Get subscribers before acquiring lock
    subscribers = manager.get_topic_subscribers(name)
    
    async with topics_lock:
        if name not in topics:
            return False
        del topics[name]
    
    # Send info message to all subscribers (outside lock)
    info_msg = {
        "type": "info",
        "topic": name,
        "msg": "topic_deleted",
        "ts": datetime.utcnow().isoformat() + "Z"
    }
    
    # Notify subscribers after releasing lock
    for client_id in subscribers:
        await manager.send_message(client_id, info_msg)
        manager.unsubscribe_client(client_id, name)
    
    return True


async def publish_message(topic: str, message: dict) -> bool:
    """Publish a message to a topic. Returns True if successful, False if topic not found."""
    # Copy subscribers before acquiring lock
    subscribers = manager.get_topic_subscribers(topic).copy()
    
    async with topics_lock:
        if topic not in topics:
            return False
        
        # Add to history
        topics[topic]["history"].append(message)
        topics[topic]["message_count"] += 1
    
    # Create event message and broadcast OUTSIDE the lock
    event_msg = {
        "type": "event",
        "topic": topic,
        "message": message,
        "ts": datetime.utcnow().isoformat() + "Z"
    }
    
    # Broadcast to all subscribers (lock-free)
    await manager.broadcast_to_topic(subscribers, event_msg)
    return True


async def subscribe_to_topic(client_id: str, topic: str, last_n: int = 0) -> Optional[list]:
    """Subscribe a client to a topic. Returns history messages if last_n > 0."""
    async with topics_lock:
        if topic not in topics:
            return None
        
        manager.subscribe_client(client_id, topic)
        
        # Get history if requested
        history = []
        if last_n > 0:
            history_deque = topics[topic]["history"]
            history = list(history_deque)[-last_n:]
        
        return history


async def unsubscribe_from_topic(client_id: str, topic: str) -> bool:
    """Unsubscribe a client from a topic. Returns True if successful, False if topic not found."""
    async with topics_lock:
        if topic not in topics:
            return False
        
        manager.unsubscribe_client(client_id, topic)
        return True


# REST API Endpoints
@app.post("/topics", response_model=TopicResponse, status_code=201)
async def create_topic_endpoint(topic: TopicCreate):
    """Create a new topic"""
    created = await create_topic(topic.name)
    if not created:
        raise HTTPException(status_code=409, detail=f"Topic '{topic.name}' already exists")
    return TopicResponse(status="created", topic=topic.name)


@app.delete("/topics/{name}", response_model=TopicResponse)
async def delete_topic_endpoint(name: str):
    """Delete a topic"""
    deleted = await delete_topic(name)
    if not deleted:
        raise HTTPException(status_code=404, detail=f"Topic '{name}' not found")
    return TopicResponse(status="deleted", topic=name)


@app.get("/topics", response_model=TopicsListResponse)
async def list_topics():
    """List all topics with subscriber counts"""
    async with topics_lock:
        topic_list = [
            TopicInfo(name=name, subscribers=len(manager.get_topic_subscribers(name)))
            for name in topics.keys()
        ]
        return TopicsListResponse(topics=topic_list)


@app.get("/health", response_model=HealthResponse)
async def health_check():
    """Health check endpoint"""
    uptime = int(time.time() - start_time)
    async with topics_lock:
        topic_count = len(topics)
        subscriber_count = len(manager.client_to_connection)
    return HealthResponse(uptime_sec=uptime, topics=topic_count, subscribers=subscriber_count)


@app.get("/stats", response_model=StatsResponse)
async def get_stats():
    """Get statistics for all topics"""
    async with topics_lock:
        stats = {
            name: {
                "messages": data["message_count"],
                "subscribers": len(manager.get_topic_subscribers(name))
            }
            for name, data in topics.items()
        }
        return StatsResponse(topics=stats)


# WebSocket endpoint
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    # Generate a temporary connection ID
    connection_id = str(uuid.uuid4())
    await websocket.accept()
    manager.connect(websocket, connection_id)
    
    client_id = None
    send_task = None
    heartbeat_task = None
    
    # Start background task to send queued messages
    async def send_queued_messages():
        queue = manager.subscriber_queues[connection_id]
        try:
            while True:
                message = await queue.get()
                await websocket.send_json(message)
        except Exception as e:
            print(f"Error in send_queued_messages for {connection_id}: {e}")
    
    send_task = asyncio.create_task(send_queued_messages())
    
    # Heartbeat task
    async def heartbeat():
        try:
            while True:
                await asyncio.sleep(HEARTBEAT_INTERVAL)
                if connection_id in manager.websocket_connections:
                    await websocket.send_json({
                        "type": "info",
                        "msg": "ping",
                        "ts": datetime.utcnow().isoformat() + "Z"
                    })
        except Exception:
            pass
    
    heartbeat_task = asyncio.create_task(heartbeat())
    
    try:
        while True:
            # Receive message from client
            data = await websocket.receive_text()
            try:
                message = json.loads(data)
            except json.JSONDecodeError:
                await websocket.send_json({
                    "type": "error",
                    "error": {
                        "code": "BAD_REQUEST",
                        "message": "Invalid JSON"
                    },
                    "ts": datetime.utcnow().isoformat() + "Z"
                })
                continue
            
            msg_type = message.get("type")
            request_id = message.get("request_id")
            
            # Handle PING
            if msg_type == "ping":
                await websocket.send_json({
                    "type": "pong",
                    "request_id": request_id,
                    "ts": datetime.utcnow().isoformat() + "Z"
                })
                continue
            
            # For subscribe/unsubscribe/publish, we need client_id
            msg_client_id = message.get("client_id")
            
            # Handle SUBSCRIBE
            if msg_type == "subscribe":
                topic = message.get("topic")
                last_n = message.get("last_n", 0)
                
                if not topic or not msg_client_id:
                    await websocket.send_json({
                        "type": "error",
                        "request_id": request_id,
                        "error": {
                            "code": "BAD_REQUEST",
                            "message": "topic and client_id are required"
                        },
                        "ts": datetime.utcnow().isoformat() + "Z"
                    })
                    continue
                
                # Register client_id if this is first time we see it
                if client_id is None:
                    if not manager.register_client(msg_client_id, connection_id):
                        await websocket.send_json({
                            "type": "error",
                            "request_id": request_id,
                            "error": {
                                "code": "BAD_REQUEST",
                                "message": f"client_id '{msg_client_id}' already connected"
                            },
                            "ts": datetime.utcnow().isoformat() + "Z"
                        })
                        continue
                    client_id = msg_client_id
                elif client_id != msg_client_id:
                    await websocket.send_json({
                        "type": "error",
                        "request_id": request_id,
                        "error": {
                            "code": "BAD_REQUEST",
                            "message": "Cannot change client_id mid-session"
                        },
                        "ts": datetime.utcnow().isoformat() + "Z"
                    })
                    continue
                
                history = await subscribe_to_topic(client_id, topic, last_n)
                if history is None:
                    await websocket.send_json({
                        "type": "error",
                        "request_id": request_id,
                        "error": {
                            "code": "TOPIC_NOT_FOUND",
                            "message": f"Topic '{topic}' does not exist"
                        },
                        "ts": datetime.utcnow().isoformat() + "Z"
                    })
                    continue
                
                # Send ACK
                await websocket.send_json({
                    "type": "ack",
                    "request_id": request_id,
                    "topic": topic,
                    "status": "ok",
                    "ts": datetime.utcnow().isoformat() + "Z"
                })
                
                # Send history if requested
                for msg in history:
                    await websocket.send_json({
                        "type": "event",
                        "topic": topic,
                        "message": msg,
                        "ts": datetime.utcnow().isoformat() + "Z"
                    })
            
            # Handle UNSUBSCRIBE
            elif msg_type == "unsubscribe":
                topic = message.get("topic")
                
                if not topic or not msg_client_id:
                    await websocket.send_json({
                        "type": "error",
                        "request_id": request_id,
                        "error": {
                            "code": "BAD_REQUEST",
                            "message": "topic and client_id are required"
                        },
                        "ts": datetime.utcnow().isoformat() + "Z"
                    })
                    continue
                
                # Verify client_id matches
                if client_id and client_id != msg_client_id:
                    await websocket.send_json({
                        "type": "error",
                        "request_id": request_id,
                        "error": {
                            "code": "BAD_REQUEST",
                            "message": "client_id mismatch"
                        },
                        "ts": datetime.utcnow().isoformat() + "Z"
                    })
                    continue
                
                success = await unsubscribe_from_topic(msg_client_id, topic)
                if not success:
                    await websocket.send_json({
                        "type": "error",
                        "request_id": request_id,
                        "error": {
                            "code": "TOPIC_NOT_FOUND",
                            "message": f"Topic '{topic}' does not exist"
                        },
                        "ts": datetime.utcnow().isoformat() + "Z"
                    })
                    continue
                
                await websocket.send_json({
                    "type": "ack",
                    "request_id": request_id,
                    "topic": topic,
                    "status": "ok",
                    "ts": datetime.utcnow().isoformat() + "Z"
                })
            
            # Handle PUBLISH
            elif msg_type == "publish":
                topic = message.get("topic")
                msg_content = message.get("message")
                
                if not topic or not msg_content:
                    await websocket.send_json({
                        "type": "error",
                        "request_id": request_id,
                        "error": {
                            "code": "BAD_REQUEST",
                            "message": "topic and message are required"
                        },
                        "ts": datetime.utcnow().isoformat() + "Z"
                    })
                    continue
                
                # Validate message has id
                if "id" not in msg_content:
                    await websocket.send_json({
                        "type": "error",
                        "request_id": request_id,
                        "error": {
                            "code": "BAD_REQUEST",
                            "message": "message.id is required"
                        },
                        "ts": datetime.utcnow().isoformat() + "Z"
                    })
                    continue
                
                # Validate message.id is a valid UUID
                try:
                    uuid.UUID(msg_content["id"])
                except (ValueError, AttributeError):
                    await websocket.send_json({
                        "type": "error",
                        "request_id": request_id,
                        "error": {
                            "code": "BAD_REQUEST",
                            "message": "message.id must be a valid UUID"
                        },
                        "ts": datetime.utcnow().isoformat() + "Z"
                    })
                    continue
                
                success = await publish_message(topic, msg_content)
                if not success:
                    await websocket.send_json({
                        "type": "error",
                        "request_id": request_id,
                        "error": {
                            "code": "TOPIC_NOT_FOUND",
                            "message": f"Topic '{topic}' does not exist"
                        },
                        "ts": datetime.utcnow().isoformat() + "Z"
                    })
                    continue
                
                await websocket.send_json({
                    "type": "ack",
                    "request_id": request_id,
                    "topic": topic,
                    "status": "ok",
                    "ts": datetime.utcnow().isoformat() + "Z"
                })
            
            else:
                await websocket.send_json({
                    "type": "error",
                    "request_id": request_id,
                    "error": {
                        "code": "BAD_REQUEST",
                        "message": f"Unknown message type: {msg_type}"
                    },
                    "ts": datetime.utcnow().isoformat() + "Z"
                })
    
    except WebSocketDisconnect:
        manager.disconnect(connection_id)
        if send_task:
            send_task.cancel()
        if heartbeat_task:
            heartbeat_task.cancel()
    except Exception as e:
        print(f"Error in websocket handler: {e}")
        manager.disconnect(connection_id)
        if send_task:
            send_task.cancel()
        if heartbeat_task:
            heartbeat_task.cancel()


# Graceful shutdown handler
@app.on_event("shutdown")
async def shutdown_event():
    """Handle graceful shutdown - close all connections"""
    print("Shutting down gracefully...")
    
    # Send shutdown notice to all clients
    shutdown_msg = {
        "type": "info",
        "msg": "server_shutdown",
        "ts": datetime.utcnow().isoformat() + "Z"
    }
    
    # Notify all connected clients
    for client_id in list(manager.client_to_connection.keys()):
        try:
            await manager.send_message(client_id, shutdown_msg)
        except:
            pass
    
    # Small delay to allow messages to be sent
    await asyncio.sleep(0.5)
    
    # Close all connections
    for connection_id in list(manager.websocket_connections.keys()):
        try:
            ws = manager.websocket_connections[connection_id]
            await ws.close()
        except:
            pass
        manager.disconnect(connection_id)
    
    print("All connections closed.")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)