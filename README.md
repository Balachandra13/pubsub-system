# Pub/Sub System

A lightweight in-memory publish-subscribe messaging system built with Python and FastAPI. Supports WebSocket connections for real-time messaging and REST API for topic management.

## Features

- WebSocket-based pub/sub messaging
- REST API for topic management
- Message history replay
- Concurrent publisher and subscriber support
- Dockerized deployment

## Quick Start

### Running Locally

1. Install dependencies:
```bash
pip install -r requirements.txt
```

2. Start the server:
```bash
python app.py
```

The server will start on `http://localhost:8000`

### Running with Docker

1. Build the image:
```bash
docker build -t pubsub-system .
```

2. Run the container:
```bash
docker run -p 8000:8000 pubsub-system
```

## API Documentation

### REST Endpoints

#### Create Topic
```bash
curl -X POST http://localhost:8000/topics \
  -H "Content-Type: application/json" \
  -d '{"name": "orders"}'
```

#### Delete Topic
```bash
curl -X DELETE http://localhost:8000/topics/orders
```

#### List Topics
```bash
curl http://localhost:8000/topics
```

#### Health Check
```bash
curl http://localhost:8000/health
```

#### Statistics
```bash
curl http://localhost:8000/stats
```

### WebSocket Protocol

Connect to `ws://localhost:8000/ws`

#### Subscribe to a Topic
```json
{
  "type": "subscribe",
  "topic": "orders",
  "client_id": "subscriber-1",
  "last_n": 5,
  "request_id": "req-123"
}
```

The server responds with an acknowledgment:
```json
{
  "type": "ack",
  "request_id": "req-123",
  "topic": "orders",
  "status": "ok",
  "ts": "2025-02-06T10:00:00Z"
}
```

If `last_n` is specified, the server sends the last N messages from topic history.

#### Publish a Message
```json
{
  "type": "publish",
  "topic": "orders",
  "message": {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "payload": {
      "order_id": "ORD-123",
      "amount": 99.5,
      "currency": "USD"
    }
  },
  "request_id": "req-456"
}
```

The server broadcasts the message to all subscribers:
```json
{
  "type": "event",
  "topic": "orders",
  "message": {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "payload": {
      "order_id": "ORD-123",
      "amount": 99.5,
      "currency": "USD"
    }
  },
  "ts": "2025-02-06T10:01:00Z"
}
```

#### Unsubscribe from a Topic
```json
{
  "type": "unsubscribe",
  "topic": "orders",
  "client_id": "subscriber-1",
  "request_id": "req-789"
}
```

#### Ping/Pong
```json
{
  "type": "ping",
  "request_id": "ping-1"
}
```

Response:
```json
{
  "type": "pong",
  "request_id": "ping-1",
  "ts": "2025-02-06T10:03:00Z"
}
```

## Testing

Run the included test suite:
```bash
python test.py
```

The test script verifies:
- REST API endpoints
- WebSocket pub/sub functionality
- Message fan-out to multiple subscribers
- History replay
- Ping/pong keepalive

## Example Usage

Open a browser console and try:

```javascript
// Connect to WebSocket
const ws = new WebSocket('ws://localhost:8000/ws');

ws.onmessage = (event) => {
  console.log('Received:', JSON.parse(event.data));
};

// Subscribe to a topic
ws.send(JSON.stringify({
  type: 'subscribe',
  topic: 'orders',
  client_id: 'browser-client',
  request_id: 'sub-1'
}));

// Publish a message
ws.send(JSON.stringify({
  type: 'publish',
  topic: 'orders',
  message: {
    id: crypto.randomUUID(),
    payload: {order_id: 'ORD-123', amount: 99.5}
  },
  request_id: 'pub-1'
}));
```

## Design Decisions

### Backpressure Handling
When a subscriber's queue reaches capacity (100 messages), the oldest message is dropped to make room for new ones. This prevents slow consumers from blocking the system while allowing them to continue receiving messages.

### Message History
Each topic maintains a buffer of the last 100 messages. Subscribers can request historical messages using the `last_n` parameter when subscribing.

### Concurrency
The system uses asyncio locks to protect shared state and handles multiple concurrent publishers and subscribers safely. Broadcast operations are performed outside of locks to prevent blocking.

### Topic Deletion
When a topic is deleted, all subscribers receive an info message notifying them of the deletion before being unsubscribed.

## Configuration

The following environment variables can be used to configure the system:

- `MAX_HISTORY_SIZE` - Number of messages to keep per topic (default: 100)
- `MAX_SUBSCRIBER_QUEUE_SIZE` - Queue size per subscriber (default: 100)
- `HEARTBEAT_INTERVAL` - Seconds between heartbeat messages (default: 30)

Example:
```bash
MAX_HISTORY_SIZE=500 python app.py
```

Or with Docker:
```bash
docker run -e MAX_HISTORY_SIZE=500 -p 8000:8000 pubsub-system
```

## Project Structure

```
.
├── app.py              # Main application
├── requirements.txt    # Python dependencies
├── Dockerfile         # Container definition
├── test.py           # Test suite
└── README.md         # This file
```

## Requirements

- Python 3.10+
- FastAPI
- Uvicorn
- WebSockets
- Pydantic

