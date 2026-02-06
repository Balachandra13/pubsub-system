#!/usr/bin/env python3
"""
Simple test script to verify the pub/sub system works correctly.
Run this after starting the server.
"""
import asyncio
import websockets
import json
import requests
import time
from uuid import uuid4

BASE_URL = "http://localhost:8000"
WS_URL = "ws://localhost:8000/ws"

def test_rest_api():
    """Test REST API endpoints"""
    print("=" * 60)
    print("Testing REST API Endpoints")
    print("=" * 60)
    
    # Health check
    print("\n1. Health Check:")
    resp = requests.get(f"{BASE_URL}/health")
    print(f"   Status: {resp.status_code}")
    print(f"   Response: {resp.json()}")
    
    # Create topic
    print("\n2. Create Topic 'orders':")
    resp = requests.post(f"{BASE_URL}/topics", json={"name": "orders"})
    print(f"   Status: {resp.status_code}")
    print(f"   Response: {resp.json()}")
    
    # Create duplicate (should fail)
    print("\n3. Create Duplicate Topic (should fail with 409):")
    resp = requests.post(f"{BASE_URL}/topics", json={"name": "orders"})
    print(f"   Status: {resp.status_code}")
    print(f"   Response: {resp.json()}")
    
    # List topics
    print("\n4. List Topics:")
    resp = requests.get(f"{BASE_URL}/topics")
    print(f"   Status: {resp.status_code}")
    print(f"   Response: {resp.json()}")
    
    # Stats
    print("\n5. Get Stats:")
    resp = requests.get(f"{BASE_URL}/stats")
    print(f"   Status: {resp.status_code}")
    print(f"   Response: {resp.json()}")
    
    print("\n✅ REST API tests completed!")


async def test_websocket():
    """Test WebSocket pub/sub functionality"""
    print("\n" + "=" * 60)
    print("Testing WebSocket Pub/Sub")
    print("=" * 60)
    
    # Create topic first
    requests.post(f"{BASE_URL}/topics", json={"name": "test-topic"})
    
    async def subscriber(client_id):
        """Subscriber client"""
        uri = WS_URL
        async with websockets.connect(uri) as websocket:
            print(f"\n[{client_id}] Connected")
            
            # Subscribe
            subscribe_msg = {
                "type": "subscribe",
                "topic": "test-topic",
                "client_id": client_id,
                "request_id": str(uuid4())
            }
            await websocket.send(json.dumps(subscribe_msg))
            print(f"[{client_id}] Sent subscribe request")
            
            # Receive messages
            message_count = 0
            while message_count < 3:  # Expect ACK + 2 events
                message = await websocket.recv()
                data = json.loads(message)
                print(f"[{client_id}] Received: {data['type']}")
                if data['type'] == 'event':
                    print(f"[{client_id}]   Message: {data['message']['payload']}")
                    message_count += 1
                elif data['type'] == 'ack':
                    print(f"[{client_id}]   Subscription confirmed")
            
            print(f"[{client_id}] ✅ Received all expected messages")
    
    async def publisher():
        """Publisher client"""
        await asyncio.sleep(1)  # Wait for subscribers to connect
        
        uri = WS_URL
        async with websockets.connect(uri) as websocket:
            print("\n[Publisher] Connected")
            
            # Publish 2 messages
            for i in range(2):
                publish_msg = {
                    "type": "publish",
                    "topic": "test-topic",
                    "message": {
                        "id": str(uuid4()),
                        "payload": f"Test message {i+1}"
                    },
                    "request_id": str(uuid4())
                }
                await websocket.send(json.dumps(publish_msg))
                print(f"[Publisher] Published message {i+1}")
                
                # Wait for ACK
                ack = await websocket.recv()
                ack_data = json.loads(ack)
                print(f"[Publisher] Received ACK: {ack_data['status']}")
                
                await asyncio.sleep(0.5)
            
            print("[Publisher] ✅ Published all messages")
    
    # Run publisher and 2 subscribers concurrently
    await asyncio.gather(
        subscriber("subscriber-1"),
        subscriber("subscriber-2"),
        publisher()
    )
    
    print("\n✅ WebSocket tests completed!")


async def test_ping_pong():
    """Test ping/pong"""
    print("\n" + "=" * 60)
    print("Testing Ping/Pong")
    print("=" * 60)
    
    async with websockets.connect(WS_URL) as websocket:
        print("\n[Ping Test] Connected")
        
        ping_msg = {
            "type": "ping",
            "request_id": "ping-test-1"
        }
        await websocket.send(json.dumps(ping_msg))
        print("[Ping Test] Sent ping")
        
        response = await websocket.recv()
        data = json.loads(response)
        print(f"[Ping Test] Received: {data['type']}")
        print(f"[Ping Test] Request ID: {data['request_id']}")
        
        if data['type'] == 'pong':
            print("✅ Ping/Pong working!")
        else:
            print("❌ Expected pong, got:", data['type'])


async def test_history_replay():
    """Test last_n history replay"""
    print("\n" + "=" * 60)
    print("Testing History Replay (last_n)")
    print("=" * 60)
    
    # Create topic
    requests.post(f"{BASE_URL}/topics", json={"name": "history-test"})
    
    # Publish some messages first
    async with websockets.connect(WS_URL) as websocket:
        print("\n[History Test] Publishing 3 messages...")
        for i in range(3):
            publish_msg = {
                "type": "publish",
                "topic": "history-test",
                "message": {
                    "id": str(uuid4()),
                    "payload": f"Historical message {i+1}"
                },
                "request_id": str(uuid4())
            }
            await websocket.send(json.dumps(publish_msg))
            ack = await websocket.recv()  # Wait for ACK
    
    # Now subscribe with last_n=2
    async with websockets.connect(WS_URL) as websocket:
        print("\n[History Test] Subscribing with last_n=2...")
        subscribe_msg = {
            "type": "subscribe",
            "topic": "history-test",
            "client_id": "history-subscriber",
            "last_n": 2,
            "request_id": str(uuid4())
        }
        await websocket.send(json.dumps(subscribe_msg))
        
        # Receive ACK and history
        messages_received = 0
        history_messages = []
        
        for _ in range(3):  # ACK + 2 history messages
            message = await websocket.recv()
            data = json.loads(message)
            print(f"[History Test] Received: {data['type']}")
            if data['type'] == 'event':
                history_messages.append(data['message']['payload'])
                print(f"[History Test]   Payload: {data['message']['payload']}")
        
        if len(history_messages) == 2:
            print("✅ History replay working! Received last 2 messages")
        else:
            print(f"❌ Expected 2 history messages, got {len(history_messages)}")


def main():
    """Run all tests"""
    print("\n" + "🚀" * 30)
    print("Pub/Sub System Test Suite")
    print("🚀" * 30)
    print("\nMake sure the server is running on http://localhost:8000")
    input("Press Enter to start tests...")
    
    try:
        # Test REST API
        test_rest_api()
        
        # Test WebSocket
        asyncio.run(test_websocket())
        
        # Test Ping/Pong
        asyncio.run(test_ping_pong())
        
        # Test History Replay
        asyncio.run(test_history_replay())
        
        print("\n" + "=" * 60)
        print("🎉 All tests completed successfully!")
        print("=" * 60)
        
    except Exception as e:
        print(f"\n❌ Test failed with error: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    main()