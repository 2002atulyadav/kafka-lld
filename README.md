# Kafka-Style Message Queue with Offset Tracking & Retention

A production-ready, thread-safe message queue system implementing the publisher-subscriber pattern in Python with **offset tracking**, **message retention policies**, **parallel subscriber processing**, and comprehensive statistics.

## 📖 Table of Contents

- [Problem Statement](#problem-statement)
- [Features](#features)
- [Architecture](#architecture)
- [Installation & Quick Start](#installation--quick-start)
- [Core Concepts](#core-concepts)
- [API Reference](#api-reference)
- [Usage Examples](#usage-examples)
- [Data Structure](#data-structure)
- [Performance](#performance)
- [Advanced Topics](#advanced-topics)

---

## Problem Statement

Design a message queue supporting the publisher-subscriber model with:

**Core Requirements:**
- ✅ Multiple topics where messages can be published
- ✅ Publishers publish messages to particular topics
- ✅ Subscribers subscribe to topics
- ✅ All subscribers receive messages published to their topics
- ✅ Subscribers run in parallel (separate threads)
- ✅ Support both string and JSON message formats

**Offset Tracking:**
- ✅ Each subscriber tracks their position in the message stream
- ✅ Subscribers can seek to specific offsets
- ✅ Subscribers can replay messages from any offset
- ✅ Offset persistence (resume from last read position)
- ✅ Track subscriber lag and message statistics

**Message Retention Policy:**
- ✅ Time-based retention (keep messages for N seconds)
- ✅ Count-based retention (keep last N messages)
- ✅ Consume-and-discard mode (delete after all subscribers consume)
- ✅ Automatic cleanup of expired messages
- ✅ Per-topic configuration

---

## Features

### 📍 Offset Tracking

Each subscriber independently tracks their position in the message stream:

```python
# Get current position
offset = mq.get_subscriber_offset("user1", "news")

# Replay messages from beginning
mq.seek_to_offset("user1", "news", offset=0)

# Track subscriber progress
lag = mq.get_subscriber_lag("user1", "news")

# Get total messages in topic
total = mq.get_message_count("news")
```

**Benefits:**
- ✅ Subscribers can resume from last read position
- ✅ Message replay without republishing
- ✅ Monitor subscriber progress and lag
- ✅ Support late subscribers (read from beginning)

### 🔄 Message Retention Policies

Configure how long messages are retained per topic:

| Mode | Description | Use Case |
|------|-------------|----------|
| `TIME_BASED` | Keep messages for N seconds | Events/logs (e.g., last 60 sec) |
| `COUNT_BASED` | Keep last N messages | News/updates (e.g., last 50) |
| `CONSUME_AND_DISCARD` | Delete after all subscribers consume | Critical alerts |
| `NO_RETENTION` | Keep all messages | Audit logs |

```python
# Time-based: Keep last 60 seconds
mq.set_retention_policy("news", retention_mode="time_based", 
                       retention_time_seconds=60)

# Count-based: Keep last 100 messages
mq.set_retention_policy("events", retention_mode="count_based", 
                       retention_count=100)

# Consume and discard
mq.set_retention_policy("alerts", retention_mode="consume_and_discard")
```

### 📊 Statistics & Monitoring

```python
# Get all topics
topics = mq.get_topics()

# Get topic statistics
stats = mq.get_topic_stats("news")
# Returns: {
#   "total_messages": 150,
#   "subscriber_count": 3,
#   "retention_policy": {...},
#   "total_size_bytes": 25600
# }

# Get subscriber lag
lag = mq.get_subscriber_lag("user1", "news")
```

### 🔄 Parallel Processing

- Each subscriber runs in its own thread (daemon thread)
- Multiple subscribers process messages concurrently
- Slow subscribers don't block fast ones
- Independent message processing per subscriber

### 🔒 Thread Safety

- All operations protected by RLock (Reentrant Lock)
- No race conditions
- Safe for multi-threaded environments
- RLock allows same thread to acquire multiple times

### 📝 Message Types

Both string and JSON messages supported:

```python
# String message
publisher.publish("news", "Breaking News!")

# JSON message
publisher.publish("events", {
    "event_type": "user_login",
    "user_id": 123,
    "timestamp": "2025-12-18T10:30:00Z"
})
```

---

## Architecture

### System Overview

```
┌─────────────────────────────────────────────────────────────┐
│                    MESSAGE QUEUE SYSTEM                     │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  Publishers                  MessageQueue                   │
│  ┌──────────────┐           ┌──────────────────────────┐   │
│  │NewsPublisher │───┐       │  __topics (Dict)         │   │
│  └──────────────┘   │       │  ├─ messages: [List]    │   │
│                     │       │  ├─ subscribers: [List]  │   │
│  ┌──────────────┐   ├──────→│  └─ retention_policy    │   │
│  │EventPublisher│───┤       │                          │   │
│  └──────────────┘   │       │  __subscriber_offsets    │   │
│                     │       │  (offset tracking)       │   │
│                     └──────→│                          │   │
│                             └──────────────────────────┘   │
│                                     ↓                       │
│  Subscribers (parallel threads)                           │
│  ┌────────────────┐  ┌────────────────┐  ┌──────────────┐ │
│  │  User1 Thread  │  │  User2 Thread  │  │  User3 Thread│ │
│  │  (offset: 5)   │  │  (offset: 3)   │  │  (offset: 2) │ │
│  └────────────────┘  └────────────────┘  └──────────────┘ │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### Data Structure

**Current Implementation:**
```python
__topics: Dict[str, Dict] = {
    "topic_name": {
        "messages": [StoredMessage, ...],  # Full history
        "subscribers": [...],               # Subscriber metadata
        "retention_policy": RetentionPolicy # Cleanup rules
    }
}

__subscriber_offsets: Dict[str, Dict[str, SubscriberOffset]]
# Tracks position for each subscriber per topic
```

### Message Publishing Flow

```
Publisher.publish(topic, msg)
    ↓
1. Create Message object
2. Create StoredMessage with timestamp & offset
3. Add to message history
4. Put in each subscriber's queue
5. Apply retention cleanup
    ↓
Subscriber._listen()
    ↓
1. Get from queue (async)
2. Process with callback
3. Advance offset
```

---

## Installation & Quick Start

### Requirements

- Python 3.8+
- No external dependencies (uses only stdlib)

### Setup

```bash
# Clone/navigate to project
cd /Users/atulyadav/learning/kafka

# Activate virtual environment (optional but recommended)
source .venv/bin/activate

# Run demo
python message_queue.py
```

### Basic Usage

```python
from message_queue import MessageQueue, Publisher, Subscriber, RetentionPolicy, RetentionMode

# Create queue
mq = MessageQueue()

# Create topic with retention policy
policy = RetentionPolicy(mode=RetentionMode.COUNT_BASED, retention_count=50)
mq.create_topic("news", policy)

# Create subscribers
handle = mq.subscribe("news", subscriber_id="user1", start_offset=0)
subscriber = Subscriber("User1", handle)
subscriber.start()

# Create publisher
publisher = Publisher("NewsBot", mq)

# Publish messages
publisher.publish("news", "Breaking news!")
publisher.publish("news", {"type": "alert", "level": "high"})

# Monitor
print(f"Offset: {subscriber.get_offset()}")
print(f"Lag: {subscriber.get_lag()}")

# Replay from beginning
subscriber.seek(0)

# Cleanup
subscriber.stop()
```

---

## Core Concepts

### Topics

A **topic** is a channel through which messages are published and consumed.

```python
mq.create_topic("news")
mq.create_topic("events")
```

Each topic has:
- Message history (list of all messages)
- Subscriber list
- Retention policy

### Offset

An **offset** is the position of a subscriber in the message stream.

- **Offset = 0**: First message ever published
- **Offset = N**: Can replay from message N onwards
- **Offset -1**: Latest message (used during subscribe)

```python
# Subscribe and start from beginning
handle = mq.subscribe("news", start_offset=0)

# Subscribe from latest messages only
handle = mq.subscribe("news", start_offset=-1)

# Subscribe from specific offset
handle = mq.subscribe("news", start_offset=100)
```

### Subscriber Lag

**Lag** = how many messages a subscriber is behind the latest.

```python
total = mq.get_message_count("news")
current_offset = subscriber.get_offset()
lag = total - current_offset  # Messages behind

if lag > 100:
    print("Subscriber falling behind!")
```

### Retention Policy

**Retention Policy** determines when messages are automatically deleted.

Applied during publish operations:
1. Check which messages have expired
2. Remove expired messages
3. Add new message
4. Continue processing

---

## API Reference

### MessageQueue Class

#### Topic Management

```python
def create_topic(self, topic_name: str, 
                retention_policy: Optional[RetentionPolicy] = None) -> None:
    """Create a new topic with optional retention policy."""

def set_retention_policy(self, topic_name: str,
                        retention_mode: Union[str, RetentionMode],
                        retention_time_seconds: Optional[int] = None,
                        retention_count: Optional[int] = None) -> None:
    """Set or update retention policy for a topic."""
```

#### Publishing & Subscribing

```python
def subscribe(self, topic_name: str, 
             subscriber_id: Optional[str] = None,
             start_offset: int = 0) -> SubscriberHandle:
    """Subscribe to a topic. Returns SubscriberHandle for consumption."""

def publish(self, topic_name: str, 
           message: Union[str, dict, Message]) -> None:
    """Publish a message to a topic."""
```

#### Offset Management

```python
def get_subscriber_offset(self, subscriber_id: str, topic_name: str) -> int:
    """Get current offset for a subscriber."""

def seek_to_offset(self, subscriber_id: str, topic_name: str, offset: int) -> bool:
    """Seek subscriber to specific offset (for replay)."""

def get_subscriber_lag(self, subscriber_id: str, topic_name: str) -> int:
    """Get subscriber lag (messages behind latest)."""

def get_message_at_offset(self, topic_name: str, offset: int) -> Optional[StoredMessage]:
    """Get specific message by offset."""
```

#### Statistics

```python
def get_message_count(self, topic_name: str) -> int:
    """Get total number of messages in topic."""

def get_topics(self) -> List[str]:
    """Get list of all topics."""

def get_subscriber_count(self, topic_name: str) -> int:
    """Get number of subscribers for a topic."""

def get_topic_stats(self, topic_name: str) -> dict:
    """Get comprehensive statistics for a topic."""
```

### Subscriber Class

```python
class Subscriber:
    def start(self) -> None:
        """Start listening in separate thread."""
    
    def stop(self) -> None:
        """Stop listening gracefully."""
    
    def seek(self, offset: int) -> bool:
        """Seek to offset (for replay)."""
    
    def get_offset(self) -> int:
        """Get current offset."""
    
    def get_lag(self) -> int:
        """Get current lag."""
```

### Publisher Class

```python
class Publisher:
    def publish(self, topic_name: str, message: Union[str, dict]) -> None:
        """Publish message to topic."""
```

---

## Usage Examples

### Example 1: Basic Pub-Sub

```python
from message_queue import MessageQueue, Publisher, Subscriber

# Setup
mq = MessageQueue()
mq.create_topic("notifications")

# Subscribe
handle = mq.subscribe("notifications", "user1")
subscriber = Subscriber("User1", handle)
subscriber.start()

# Publish
publisher = Publisher("NotificationService", mq)
publisher.publish("notifications", "Hello User1!")

import time
time.sleep(1)

# Cleanup
subscriber.stop()
```

### Example 2: Multiple Subscribers

```python
# Create multiple subscribers to same topic
handles = []
subscribers = []

for i in range(3):
    h = mq.subscribe("news", f"user{i}")
    s = Subscriber(f"User{i}", h)
    s.start()
    handles.append(h)
    subscribers.append(s)

# All subscribers receive same message
publisher.publish("news", "News for everyone!")

time.sleep(1)

# All have processed 1 message
for sub in subscribers:
    print(f"{sub.name}: offset={sub.get_offset()}")

# Cleanup
for sub in subscribers:
    sub.stop()
```

### Example 3: Message Replay

```python
# Subscribe and receive 5 messages
handle = mq.subscribe("news", "user1")
subscriber = Subscriber("User1", handle)
subscriber.start()

# Publish 5 messages
for i in range(5):
    publisher.publish("news", f"Message {i}")

time.sleep(1)
print(f"Offset after consuming 5: {subscriber.get_offset()}")  # 5

# Replay from beginning
subscriber.seek(0)

time.sleep(1)
print(f"Offset after replay: {subscriber.get_offset()}")  # 5

subscriber.stop()
```

### Example 4: Retention Policy

```python
# Time-based retention (keep last 60 seconds)
mq.create_topic("logs")
mq.set_retention_policy("logs", 
                       retention_mode="time_based",
                       retention_time_seconds=60)

# Messages older than 60 seconds automatically deleted
publisher.publish("logs", "Log entry")

# Count-based retention (keep last 100 messages)
mq.create_topic("events")
mq.set_retention_policy("events",
                       retention_mode="count_based", 
                       retention_count=100)

# Only last 100 messages kept
for i in range(500):
    publisher.publish("events", f"Event {i}")
```

### Example 5: Custom Callback

```python
def process_event(message):
    content = message.get_content()
    if message.is_json():
        print(f"Event: {content['type']}")
    else:
        print(f"Text: {content}")

handle = mq.subscribe("events", "processor")
subscriber = Subscriber("EventProcessor", handle, callback=process_event)
subscriber.start()

publisher.publish("events", {"type": "login"})
publisher.publish("events", "plain text message")
```

### Example 6: Late Subscriber (Catch-up)

```python
# Publish some messages first
for i in range(10):
    publisher.publish("news", f"Message {i}")

# Late subscriber joins - gets only latest
handle = mq.subscribe("news", "late_user", start_offset=-1)
subscriber = Subscriber("LateUser", handle)
subscriber.start()

# Next message goes to late subscriber
publisher.publish("news", "Message 10")

print(f"LateUser received message {subscriber.get_offset()}")  # 1 (just latest)

subscriber.stop()
```

---

## Data Structure

### Core Components

Each topic stored as:
```python
{
    "messages": [StoredMessage, ...],        # Message history
    "subscribers": [...],                    # Subscriber queues
    "retention_policy": RetentionPolicy      # Cleanup rules
}
```

Each subscriber tracks:
```python
SubscriberOffset(
    subscriber_id="user1",
    current_offset=5  # Position in message stream
)
```

### Why This Design?

**Per-Subscriber Queues:**
- ✅ Slow subscribers don't block fast ones
- ✅ Each subscriber processes independently
- ✅ Messages persist if subscriber is slow
- ✅ Full parallelism

**Message History:**
- ✅ Full access to message history
- ✅ Enables offset-based replay
- ✅ Supports late subscribers
- ✅ Audit trail

**Retention Policy:**
- ✅ Automatic cleanup
- ✅ Prevents unbounded memory growth
- ✅ Flexible retention strategies
- ✅ Per-topic configuration

---

## Performance

### Time Complexity

| Operation | Complexity | Notes |
|-----------|-----------|-------|
| create_topic() | O(1) | Constant |
| subscribe() | O(1) | Constant |
| publish() | O(s+c) | s=subscribers, c=cleanup |
| seek_to_offset() | O(1) | Direct assignment |
| get_subscriber_lag() | O(1) | Subtraction |
| get_message_count() | O(1) | List length |
| cleanup_messages() | O(m) | Amortized |

### Space Complexity

```
Overall: O(t + s + m)
where:
  t = number of topics
  s = total subscribers
  m = total messages (subject to retention)
```

### Memory Usage Example

```
1 topic, 100 subscribers, 1000 messages (100 bytes each)

Messages:          1000 × 150 bytes ≈ 150 KB
Subscriber queues: 100 × overhead ≈ 50 KB
Offset tracking:   100 × tracking ≈ 10 KB
Other structures:                   ≈ 20 KB
────────────────────────────────────────
Total: ≈ 230 KB

With count-based retention (last 100 messages):
Messages: 100 × 150 bytes ≈ 15 KB
Savings: ≈ 215 KB
```

---

## Advanced Topics

### Thread Safety

All operations are thread-safe using `RLock`:

```python
# Multiple publishers concurrently - safe
import threading

threads = []
for i in range(10):
    t = threading.Thread(
        target=lambda i=i: publisher.publish("news", f"Message {i}")
    )
    threads.append(t)
    t.start()

for t in threads:
    t.join()
```

### Common Patterns

**Pattern 1: Monitor Subscriber Lag**
```python
while True:
    lag = mq.get_subscriber_lag("user1", "news")
    if lag > 100:
        print("Subscriber falling behind!")
    time.sleep(5)
```

**Pattern 2: Catch Up from Lag**
```python
total = mq.get_message_count("news")
subscriber.seek(max(0, total - 10))  # Jump to last 10
```

**Pattern 3: Topic Health Check**
```python
stats = mq.get_topic_stats("news")
if stats["subscriber_count"] == 0:
    print("WARNING: No subscribers!")
```

**Pattern 4: Bounded Retention**
```python
mq.set_retention_policy("logs",
    retention_mode="time_based",
    retention_time_seconds=3600)  # 1 hour
```

---

## Project Structure

```
kafka/
├── Problem.txt                      # Requirements
├── README.md                         # This file
├── message_queue.py                  # Implementation (600+ lines)
├── DATA_STRUCTURE_EXPLANATION.md    # Data structure deep dive
├── RLOCK_AND_GIL_EXPLANATION.md    # Threading concepts
└── .venv/                           # Virtual environment
```

---

## Additional Resources

For more details:
- **Data Structures**: See `DATA_STRUCTURE_EXPLANATION.md`
- **Threading & Concurrency**: See `RLOCK_AND_GIL_EXPLANATION.md`
- **Apache Kafka**: https://kafka.apache.org/
- **Python Threading**: https://docs.python.org/3/library/threading.html

---

## License

Educational implementation for learning purposes.

---

**Version:** 2.0 (with Offset Tracking & Retention Policy)  
**Last Updated:** December 18, 2025
