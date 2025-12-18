# Message Queue - Publisher-Subscriber Model

A thread-safe, production-ready implementation of a message queue system supporting the publisher-subscriber pattern in Python. This system supports both **string and JSON messages** and allows **parallel subscriber processing**.

## Problem Statement

Design a message queue supporting the publisher-subscriber model with the following requirements:

- ✅ Support multiple topics where messages can be published
- ✅ Publishers should be able to publish messages to particular topics
- ✅ Subscribers should be able to subscribe to topics
- ✅ When a message is published to a topic, all subscribers receive it
- ✅ Subscribers should run in parallel
- ✅ Support both string and JSON message formats

## Data Structure Overview

### Core Data Structure: `Dict[str, List[Queue]]`

```python
self.__topics: Dict[str, List[Queue]] = defaultdict(list)
```

**Visual Representation:**

```
MessageQueue
│
└─ __topics (Dictionary)
    │
    ├─ "news" (Topic)
    │   └─ [Queue1 (User1), Queue2 (User2), Queue3 (User3)]
    │
    ├─ "events" (Topic)
    │   └─ [Queue4 (User4), Queue5 (User5)]
    │
    └─ "sports" (Topic)
        └─ [Queue6 (User6)]
```

**How It Works:**

1. **Dictionary** maps topic names → subscriber queues
2. **List** holds all subscriber queues for that topic
3. **Queue** is a thread-safe buffer for each individual subscriber
4. When publishing, message goes to **all queues** in that topic's list

**Example Flow:**

```
publish("news", "Breaking News!")
    ↓
Get __topics["news"] → [Queue1, Queue2, Queue3]
    ↓
Put message in Queue1 ✓
Put message in Queue2 ✓
Put message in Queue3 ✓
    ↓
User1 receives from Queue1 (in Thread1)
User2 receives from Queue2 (in Thread2) - simultaneously!
User3 receives from Queue3 (in Thread3) - simultaneously!
```

---

## Architecture

### Core Components

#### 1. **Message Class**
Represents a message that can be either string or JSON format.

```python
message = Message("Hello World")  # String message
message = Message({"type": "event", "data": {...}})  # JSON message
```

**Key Methods:**
- `is_json()` - Check if message is JSON type
- `is_string()` - Check if message is string type
- `get_content()` - Get the message content
- `to_string()` - Convert to string representation

---

#### 2. **MessageQueue Class**
Central hub that manages topics and distributes messages to subscribers.

**Key Methods:**
- `create_topic(topic_name)` - Create a new topic
- `subscribe(topic_name)` - Subscribe to a topic (returns Queue)
- `publish(topic_name, message)` - Publish message to all subscribers
- `get_topics()` - Get list of all topics
- `get_subscriber_count(topic_name)` - Get subscriber count for a topic

**Thread Safety:** Uses `RLock` to prevent race conditions.

---

#### 3. **Subscriber Class**
Listens to messages from a topic in a separate thread.

**Key Methods:**
- `start()` - Start listening for messages
- `stop()` - Stop listening gracefully
- Custom callback function support for message processing

**Parallel Execution:** Each subscriber runs in its own daemon thread.

---

#### 4. **Publisher Class**
Publishes messages to topics.

**Key Methods:**
- `publish(topic_name, message)` - Publish string or JSON message

---

## Features

### ✨ Supported Message Types

#### String Messages
```python
publisher.publish("news", "Breaking News: Python is awesome!")
```

#### JSON Messages
```python
publisher.publish("events", {
    "event_type": "user_login",
    "user_id": 123,
    "timestamp": "2025-12-18T10:30:00Z"
})
```

### 🔄 Parallel Processing
- Each subscriber runs in its own thread
- Multiple subscribers process messages concurrently
- Thread-safe using RLock mechanism

### 🔒 Thread Safety
- All operations are protected by locks
- No race conditions
- Safe for multi-threaded environments

### Key Characteristics
- **Decoupled Architecture**: Publishers don't need to know about subscribers
- **Dynamic Topic Creation**: Topics are auto-created on first publish/subscribe
- **Graceful Shutdown**: Subscribers can be stopped cleanly
- **Type Flexibility**: Handle both strings and JSON seamlessly
- **Per-Subscriber Queues**: Each subscriber has their own queue (no interference)

---

## Data Structure Deep Dive

### Why Per-Subscriber Queues?

Instead of a single shared queue, each subscriber gets their **own Queue**:

**Benefits:**
- ✅ Slow subscribers don't block fast ones
- ✅ Each subscriber processes independently
- ✅ Messages persist in queue if subscriber is slow
- ✅ Parallel processing is truly independent

**Visual Comparison:**

```
❌ Single Shared Queue (Bad):
Pub → [Queue] → All subscribers (bottleneck!)
      
✅ Per-Subscriber Queues (Good):
Pub → Queue1 → User1 (fast)
   → Queue2 → User2 (slow)  ← doesn't block User1
   → Queue3 → User3 (medium)
```

### Memory Layout

```
MessageQueue Instance:
├── __topics: Dict
│   ├── "news": [Queue, Queue, Queue]
│   ├── "events": [Queue]
│   └── "sports": [Queue, Queue]
│
└── __lock: RLock (protects __topics)
```

For a complete visual walkthrough with examples, see **DATA_STRUCTURE_EXPLANATION.md**.

---

## Key Concepts

---

## Usage Example

### Basic Setup

```python
from message_queue import MessageQueue, Publisher, Subscriber
import time

# Create message queue
mq = MessageQueue()

# Create topics
mq.create_topic("news")
mq.create_topic("events")

# Create publishers
news_publisher = Publisher("NewsPublisher", mq)
events_publisher = Publisher("EventsPublisher", mq)

# Create subscribers
subscriber1_queue = mq.subscribe("news")
subscriber1 = Subscriber("User1", subscriber1_queue)

# Start subscriber (runs in parallel)
subscriber1.start()

# Publish messages
news_publisher.publish("news", "Hello World!")
events_publisher.publish("events", {"type": "event", "id": 1})

# Stop subscriber
time.sleep(1)
subscriber1.stop()
```

### Multiple Subscribers to Same Topic

```python
# Create subscribers for same topic
subscriber1_queue = mq.subscribe("news")
subscriber2_queue = mq.subscribe("news")

subscriber1 = Subscriber("User1", subscriber1_queue)
subscriber2 = Subscriber("User2", subscriber2_queue)

# Start both subscribers
subscriber1.start()
subscriber2.start()

# Publish once - both subscribers receive it
publisher.publish("news", "Message for everyone!")
```

### Custom Message Callback

```python
def custom_handler(message):
    if message.is_json():
        print(f"Got JSON: {message.get_content()}")
    else:
        print(f"Got String: {message.get_content()}")

subscriber = Subscriber("User1", subscriber_queue, callback=custom_handler)
subscriber.start()
```

---

## Running the Demo

```bash
python message_queue.py
```

### Expected Output

```
=== Publishing String Messages ===
[NewsPublisher] Published String to 'news': Breaking News: Python is awesome!
[User1] Received String: Breaking News: Python is awesome!
[User2] Received String: Breaking News: Python is awesome!

=== Publishing JSON Messages ===
[EventsPublisher] Published JSON to 'events': {"event_type": "user_login", "user_id": 123, "timestamp": "2025-12-18T10:30:00Z"}
[User3] Received JSON: {
  "event_type": "user_login",
  "user_id": 123,
  "timestamp": "2025-12-18T10:30:00Z"
}

--- Message Queue Statistics ---
Topics: ['news', 'events']
Subscribers for 'news': 2
Subscribers for 'events': 1
```

---

## Design Patterns Used

### 1. **Publisher-Subscriber Pattern**
- Decouples message producers from consumers
- Allows dynamic subscription at runtime
- Supports one-to-many communication

### 2. **Observer Pattern**
- Subscribers automatically notified of new messages
- Callback mechanism for custom processing

### 3. **Thread Pool Pattern**
- Each subscriber runs in its own thread
- Enables parallel message processing

### 4. **Queue Pattern**
- Thread-safe queue for message buffering
- Ensures FIFO message delivery per subscriber

---

## Thread Safety & Synchronization

### RLock (Reentrant Lock)
- Prevents simultaneous modifications to topics dictionary
- Allows same thread to acquire lock multiple times
- Protects `subscribe()` and `publish()` operations

### Queue Thread Safety
- Python's `Queue` is inherently thread-safe
- No explicit locking needed for queue operations
- Handles producer-consumer synchronization

---

## Performance Characteristics

| Operation | Time Complexity | Space Complexity |
|-----------|-----------------|------------------|
| Create Topic | O(1) | O(1) |
| Subscribe | O(1) | O(1) |
| Publish | O(n) where n = subscribers | O(1) |
| Get Topics | O(m) where m = topics | O(m) |

---

## Limitations & Future Enhancements

### Current Limitations
- In-memory only (no persistence)
- No message ordering guarantees across topics
- No message filtering or routing rules
- Single machine (no distributed support)

### Potential Enhancements
1. **Message Persistence**: Add database/file storage
2. **Message Filtering**: Support topic patterns and message filtering
3. **Priority Queues**: Priority-based message delivery
4. **Distributed Support**: Cluster with multiple nodes
5. **Message Retention**: Configurable message TTL
6. **Dead Letter Queue**: Handle failed message processing
7. **Metrics & Monitoring**: Track publish/subscribe rates
8. **Backpressure Handling**: Handle slow subscribers

---

## Code Structure

```
kafka/
├── Problem.txt          # Problem statement
├── README.md           # This file
├── message_queue.py    # Main implementation
│   ├── Message        # Message wrapper class
│   ├── MessageQueue   # Central queue manager
│   ├── Subscriber     # Consumer implementation
│   ├── Publisher      # Producer implementation
│   └── Example usage  # Demo code
```

---

## Testing

The example usage section includes a complete demo with:
- Multiple topics (news, events)
- Multiple publishers
- Multiple subscribers to same topic
- Both string and JSON messages
- Parallel processing verification
- Statistics display

Run with: `python message_queue.py`

---

## Author Notes

This implementation demonstrates key concepts of low-level system design:
- Thread synchronization and safety
- Producer-consumer patterns
- Queue-based message passing
- Event-driven architecture
- Clean separation of concerns

---

## License

This is an educational implementation for learning purposes.
