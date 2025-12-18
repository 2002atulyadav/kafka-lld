# Message Queue Data Structure - Deep Dive

## Overview

The Message Queue uses a specific data structure to manage topics and distribute messages to subscribers. Let's break it down step by step.

---

## Core Data Structures

### 1. Topics Dictionary (Message & Policy Storage)
```python
self.__topics: Dict[str, Dict] = {
    "topic_name": {
        "messages": [StoredMessage, ...],      # All messages with metadata
        "subscribers": [...],                   # Subscriber info
        "retention_policy": RetentionPolicy    # Retention settings
    }
}
```

| Component | Meaning |
|-----------|---------|
| `Dict[str, Dict]` | Dictionary mapping topic names to topic data |
| `"messages": [StoredMessage]` | List of messages with timestamp and offset |
| `"subscribers": [...]` | List of subscriber queues |
| `"retention_policy"` | How long/many messages to keep |

### 2. Subscriber Offsets Dictionary (Offset Tracking)
```python
self.__subscriber_offsets: Dict[str, Dict[str, SubscriberOffset]] = {
    "topic_name": {
        "subscriber_id": SubscriberOffset(current_offset=5),
        "subscriber_id2": SubscriberOffset(current_offset=3)
    }
}
```

| Component | Meaning |
|-----------|---------|
| `Dict[str, Dict]` | Topic → {subscriber_id → offset} mapping |
| `SubscriberOffset` | Tracks current offset for each subscriber |
| `current_offset` | Next message position to read |

## StoredMessage & SubscriberOffset Classes

### StoredMessage - Message with Metadata
```python
@dataclass
class StoredMessage:
    content: Message           # The actual message
    timestamp: float           # When it was published
    offset: int                # Unique message identifier
```

Example:
```
StoredMessage(
    content=Message("Breaking News!"),
    timestamp=1703000000.123,
    offset=0
)
```

### SubscriberOffset - Offset Tracker
```python
@dataclass
class SubscriberOffset:
    subscriber_id: str         # Which subscriber
    current_offset: int = 0    # What message to read next
```

Example:
```
SubscriberOffset(
    subscriber_id="user1",
    current_offset=5          # Next unread message has offset 5
)
```

### RetentionPolicy - Message Retention Rules
```python
@dataclass
class RetentionPolicy:
    mode: RetentionMode = NO_RETENTION
    retention_time_seconds: Optional[int] = None
    retention_count: Optional[int] = None
```

Modes:
- `TIME_BASED`: Keep messages for N seconds
- `COUNT_BASED`: Keep last N messages
- `CONSUME_AND_DISCARD`: Delete after all subscribers consume
- `NO_RETENTION`: Keep forever

### Initial State (Empty)

```
MessageQueue
├── __topics: {} (empty)
└── __subscriber_offsets: {} (empty)
```

---

### After Creating Topic "news" with Retention Policy

```python
mq.create_topic("news", 
    retention_policy=RetentionPolicy(
        mode=RetentionMode.COUNT_BASED, 
        retention_count=50
    )
)
```

```
MessageQueue
├── __topics: {
│     "news": {
│       "messages": [],
│       "subscribers": [],
│       "retention_policy": RetentionPolicy(COUNT_BASED, count=50)
│     }
│   }
└── __subscriber_offsets: {
      "news": {}
    }
```

---

### After Subscribing 3 Users to "news"

```python
user1_handle = mq.subscribe("news", "user1", start_offset=0)
user2_handle = mq.subscribe("news", "user2", start_offset=0)
user3_handle = mq.subscribe("news", "user3", start_offset=-1)  # Start from end
```

```
MessageQueue
├── __topics: {
│     "news": {
│       "messages": [],
│       "subscribers": [
│         {"id": "user1", "queue": Queue1},
│         {"id": "user2", "queue": Queue2},
│         {"id": "user3", "queue": Queue3}
│       ],
│       "retention_policy": RetentionPolicy(...)
│     }
│   }
└── __subscriber_offsets: {
      "news": {
        "user1": SubscriberOffset(current_offset=0),
        "user2": SubscriberOffset(current_offset=0),
        "user3": SubscriberOffset(current_offset=0)
      }
    }
```

Each subscriber has:
- A personal Queue for message delivery
- A SubscriberOffset tracking their position

---

### After Subscribing to Multiple Topics

```python
mq.create_topic("news")
mq.create_topic("events")

user1_news = mq.subscribe("news", "user1")
user2_news = mq.subscribe("news", "user2")
user3_events = mq.subscribe("events", "user3")
```

```
MessageQueue
├── __topics: {
│     "news": {
│       "messages": [],
│       "subscribers": [user1, user2],
│       "retention_policy": RetentionPolicy(...)
│     },
│     "events": {
│       "messages": [],
│       "subscribers": [user3],
│       "retention_policy": RetentionPolicy(...)
│     }
│   }
└── __subscriber_offsets: {
      "news": {
        "user1": SubscriberOffset(offset=0),
        "user2": SubscriberOffset(offset=0)
      },
      "events": {
        "user3": SubscriberOffset(offset=0)
      }
    }
```

---

## Publishing Messages - Step by Step

### Step 1: Publisher Publishes to "news"

```python
publisher.publish("news", "Breaking News!")
```

### Step 2: StoredMessage Created with Metadata

```python
# Internally created:
stored_message = StoredMessage(
    content=Message("Breaking News!"),
    timestamp=1703001234.567,
    offset=0  # Global message counter
)

# Add to topic messages
self.__topics["news"]["messages"].append(stored_message)
```

### Step 3: Message Distributed to All Subscribers

```python
# For each subscriber queue in this topic:
for subscriber in self.__topics["news"]["subscribers"]:
    subscriber["queue"].put(stored_message)
```

### Step 4: Offsets Track Position

```
Offsets update as subscribers consume:

user1: offset=0 → reads msg0 → advance() → offset=1
user2: offset=0 → reads msg0 → advance() → offset=1

Lag calculation:
Total messages: 1
user1 lag: 1 - 1 = 0 (caught up)
user2 lag: 1 - 1 = 0 (caught up)
```

### Step 5: Retention Policy Applied

```python
# After publishing, cleanup is called:
if policy.mode == RetentionMode.TIME_BASED:
    # Remove messages older than retention_time_seconds
    
elif policy.mode == RetentionMode.COUNT_BASED:
    # Keep only last retention_count messages
    # Example: keep only 50 newest messages
    messages = messages[-50:]
```

### Complete Message Distribution Flow

```
Publisher sends: "Breaking News!"
                    ↓
        Create StoredMessage with:
        - content: "Breaking News!"
        - timestamp: 1703001234.567
        - offset: 0
                    ↓
        Add to __topics["news"]["messages"]
                    ↓
        Distribute to all subscriber queues:
        ┌────────────────┬────────────────┐
        ↓                ↓
    Queue(user1)    Queue(user2)
    [StoredMsg0]    [StoredMsg0]
        ↓                ↓
    user1 receives   user2 receives
    Updates offset   Updates offset
    user1: 0→1       user2: 0→1
        ↓                ↓
    Both process independently in parallel! ✓
        ↓
    Retention cleanup:
    - Check if messages expired
    - Remove old ones based on policy
```

---

## Data Flow Diagram

## Data Flow Diagram - Complete Architecture

### With Offset Tracking & Retention

```
┌────────────────────────────────────────────────────────────────────┐
│                      MESSAGE QUEUE SYSTEM                          │
├────────────────────────────────────────────────────────────────────┤
│                                                                    │
│  Publishers                MessageQueue                            │
│  ┌──────────────┐         ┌──────────────────────────────┐        │
│  │NewsPublisher │───┐     │  __topics                    │        │
│  └──────────────┘   │     │  {                           │        │
│                     │     │    "news": {                 │        │
│  ┌──────────────┐   ├────→│      messages: [             │        │
│  │EventPublisher│───┤     │        StoredMsg{            │        │
│  └──────────────┘   │     │          offset: 0,          │        │
│                     │     │          timestamp: T,       │        │
│                     └────→│          content: "..."      │        │
│                           │        }, ...                │        │
│                           │      ],                      │        │
│                           │      subscribers: [          │        │
│                           │        {id:"user1",Q1},      │        │
│                           │        {id:"user2",Q2}       │        │
│                           │      ],                      │        │
│                           │      retention_policy: {     │        │
│                           │        mode: COUNT_BASED,    │        │
│                           │        count: 50             │        │
│                           │      }                       │        │
│                           │    }                         │        │
│                           │  }                           │        │
│                           └──────────────────────────────┘        │
│                                      ↓                            │
│                           __subscriber_offsets                    │
│                           {                                       │
│                             "news": {                             │
│                               "user1": offset=5,                  │
│                               "user2": offset=3,                  │
│                               "user3": offset=10                  │
│                             }                                     │
│                           }                                       │
│                                                                    │
│  Subscribers (parallel threads with independent offsets)          │
│  ┌────────────────┐  ┌────────────────┐  ┌──────────────┐       │
│  │ User1 Thread   │  │ User2 Thread   │  │ User3 Thread │       │
│  │ offset: 5      │  │ offset: 3      │  │ offset: 10   │       │
│  │ lag: 0 (full)  │  │ lag: 2 (slow)  │  │ lag: -5(fast)│       │
│  └────────────────┘  └────────────────┘  └──────────────┘       │
│                                                                    │
└────────────────────────────────────────────────────────────────────┘
```

### Offset Tracking Example

```
Message Timeline:
┌─────┬─────┬─────┬─────┬─────┬─────┬─────┬──────┐
│Msg0 │Msg1 │Msg2 │Msg3 │Msg4 │Msg5 │Msg6 │... │
└─────┴─────┴─────┴─────┴─────┴─────┴─────┴──────┘
 offset 0    1     2     3     4     5     6    ...

Subscriber States:
user1: current_offset=5  → will read Msg5 next
user2: current_offset=3  → will read Msg3 next  
user3: current_offset=10 → will read Msg10 next (not yet published)

Lag (messages behind):
total_messages = 7 (Msg0-Msg6 exist)
user1 lag = 7 - 5 = 2 messages behind
user2 lag = 7 - 3 = 4 messages behind
user3 lag = 7 - 10 = -3 (ahead! waiting for future messages)
```

---

## Subscriber Queues with Offset Tracking

### Queue Internal Structure (for one Subscriber)

```
User1's Queue (FIFO buffer of StoredMessages):
┌──────────────────────────────────────────────────┐
│ FIFO Message Buffer with Offsets                 │
├──────────────────────────────────────────────────┤
│ [offset=0] StoredMessage{                         │
│   content: "Breaking News!",                     │
│   timestamp: 1703001000.123,                     │
│   offset: 0                                      │
│ }                                                │
│ [offset=1] StoredMessage{                         │
│   content: "Update v2",                          │
│   timestamp: 1703001010.456,                     │
│   offset: 1                                      │
│ }                                                │
│ [offset=2] StoredMessage{                         │
│   content: "New feature",                        │
│   timestamp: 1703001020.789,                     │
│   offset: 2                                      │
│ }                                                │
│ [offset=3] (empty - waiting for next message)    │
└──────────────────────────────────────────────────┘
       ↑
  user1's current_offset=3
  (next message to read has offset 3)
```

### Offset Advancement Workflow

```
Initial State:
user1: current_offset = 0
Queue: [Msg0, Msg1, Msg2, Msg3]

Step 1: Read message at offset 0
message = Queue.get()  # Gets Msg0
→ Msg0 (offset=0) delivered to subscriber

Step 2: Commit offset (after processing)
offset_tracker.advance()  # current_offset: 0 → 1

New State:
user1: current_offset = 1
Queue: [Msg1, Msg2, Msg3, ...]

Step 3: Read message at offset 1
message = Queue.get()  # Gets Msg1
→ Msg1 (offset=1) delivered to subscriber

Step 4: Commit offset
offset_tracker.advance()  # current_offset: 1 → 2

Final State:
user1: current_offset = 2
Lag calculation: total_messages(4) - current_offset(2) = 2
```

---

## Complete Example with Data Structure

### Setup Phase

```python
mq = MessageQueue()
mq.create_topic("news", RetentionPolicy(mode=RetentionMode.COUNT_BASED, retention_count=50))
mq.create_topic("sports", RetentionPolicy(mode=RetentionMode.TIME_BASED, retention_time_seconds=300))
```

**Data Structure:**
```
__topics = {
    "news": {
      "messages": [],
      "subscribers": [],
      "retention_policy": RetentionPolicy(COUNT_BASED, 50)
    },
    "sports": {
      "messages": [],
      "subscribers": [],
      "retention_policy": RetentionPolicy(TIME_BASED, 300s)
    }
}

__subscriber_offsets = {
    "news": {},
    "sports": {}
}
```

### Subscription Phase

```python
user1_news = mq.subscribe("news", "user1", start_offset=0)
user2_news = mq.subscribe("news", "user2", start_offset=0)
user3_sports = mq.subscribe("sports", "user3", start_offset=0)
```

**Data Structure:**
```
__topics = {
    "news": {
      "messages": [],
      "subscribers": [
        {"id": "user1", "queue": Queue1},
        {"id": "user2", "queue": Queue2}
      ],
      "retention_policy": RetentionPolicy(...)
    },
    "sports": {
      "messages": [],
      "subscribers": [
        {"id": "user3", "queue": Queue3}
      ],
      "retention_policy": RetentionPolicy(...)
    }
}

__subscriber_offsets = {
    "news": {
      "user1": SubscriberOffset(current_offset=0),
      "user2": SubscriberOffset(current_offset=0)
    },
    "sports": {
      "user3": SubscriberOffset(current_offset=0)
    }
}
```

### Publishing Phase 1: Publish to "news"

```python
mq.publish("news", "Breaking News!")
```

**Process:**
1. Create `StoredMessage(content="Breaking News!", timestamp=..., offset=0)`
2. Add to `__topics["news"]["messages"]`
3. Put StoredMessage into Queue1 and Queue2
4. Advance offsets (user1: 0→1, user2: 0→1)
5. Apply retention policy (still < 50 messages)

**Data Structure (After Publish):**
```
__topics["news"]["messages"] = [
  StoredMessage{offset:0, content:"Breaking News!", timestamp:T1}
]

Queue1 (User1): [StoredMsg0]  →  user1 reads  →  offset: 0→1, lag:0
Queue2 (User2): [StoredMsg0]  →  user2 reads  →  offset: 0→1, lag:0
Queue3 (User3): []            →  (waiting)

__subscriber_offsets = {
    "news": {
      "user1": offset=1,
      "user2": offset=1
    },
    "sports": {
      "user3": offset=0
    }
}
```

### Publishing Phase 2: Publish to "sports" with Replay

```python
mq.publish("sports", "Goal scored!")
# User1 seeks back to offset 0 (replay all messages)
user1_news.seek(offset=0)
```

**Data Structure (After Publish + Seek):**
```
__topics["news"]["messages"] = [
  StoredMsg0{offset:0, ...}
]

__topics["sports"]["messages"] = [
  StoredMessage{offset:1, content:"Goal scored!", timestamp:T2}
]

Offsets after seek:
__subscriber_offsets = {
    "news": {
      "user1": offset=0,  ← Seeked back!
      "user2": offset=1
    },
    "sports": {
      "user3": offset=0   ← (gets new message)
    }
}

Lag (messages behind):
user1 lag: total(1) - offset(0) = 1 (has old message to replay)
user2 lag: total(1) - offset(1) = 0 (caught up)
user3 lag: total(1) - offset(0) = 1 (has new message)
```

---

## Why This Design?

### Separation of Concerns

```
┌─────────────────────────────────────────┐
│         Single Queue per Subscriber     │
├─────────────────────────────────────────┤
│                                         │
│  Pros:                                  │
│  ✓ No interference between subscribers  │
│  ✓ Each subscriber can read at own pace │
│  ✓ Slow subscriber doesn't block others │
│  ✓ Messages persist in queue if slow    │
│                                         │
│  Example:                               │
│  User1 reads message fast               │
│  User2 reads message slow               │
│  → User1 not blocked by User2           │
│                                         │
└─────────────────────────────────────────┘
```

### Parallel Processing with Offsets

```
All subscribers process independently with their own offsets:

Topic: "news"
Messages: [Msg0, Msg1, Msg2, ...]

Queue1 (User1): [StoredMsg0, StoredMsg1, ...]
  user1 offset: 0  →  1  →  2  →  ...
  user1 lag: 3 → 2 → 1 → 0 (catching up)

Queue2 (User2): [StoredMsg0, StoredMsg1, ...]
  user2 offset: 0  →  (slow, still reading Msg0)
  user2 lag: 3 (behind User1)

Queue3 (User3): [StoredMsg0, ...]
  user3 offset: 0  →  1  →  2  →  3 (ahead!)
  user3 lag: 0 (caught up and waiting)

All threads run simultaneously!
Each has independent offset tracking! ✓
```

---

## Memory Layout

### Physical Memory View with Offsets

```
MessageQueue Object:
┌──────────────────────────────────────────────────┐
│ __topics (Dict[str, Dict])                       │
│  ├─ "news" ──→ {                                 │
│  │             "messages": [StoredMsg, ...]  ────┼→ Heap
│  │             "subscribers": [Sub1, Sub2]   ────┼→ Heap
│  │             "retention_policy": Policy    ────┼→ Heap
│  │           }                                   │
│  │                                               │
│  └─ "events" ──→ {...}                           │
│                                                  │
│ __subscriber_offsets (Dict[str, Dict])          │
│  ├─ "news" ──→ {                                 │
│  │             "user1": SubscriberOffset ───────┼→ Heap
│  │             "user2": SubscriberOffset ───────┼→ Heap
│  │           }                                   │
│  │                                               │
│  └─ "events" ──→ {...}                           │
│                                                  │
│ __lock (RLock)                                   │
│ __message_counter (int) = 42                     │
└──────────────────────────────────────────────────┘
```

---

## Thread Safety - Lock Protection

### Without Lock (Dangerous)

```
Thread 1                          Thread 2
subscribe("news")                 subscribe("news")
  check if "news" exists            check if "news" exists
  (yes)                             (yes, due to T1)
  ↓                                 ↓
  append Queue1 to list    →←      append Queue2 to list
  (context switch)         (race condition!)
  
Possible Result: One queue might be lost!
```

### With RLock (Safe)

```
Thread 1                          Thread 2
subscribe("news")                 subscribe("news")
  acquire __lock                    waiting...
  check if "news" exists
  append Queue1
  release __lock                    acquire __lock
                                    check if "news" exists
                                    append Queue2
                                    release __lock

Result: Both queues safely added! ✓
```

---

## Example Code Walkthrough with Offsets

```python
# Create queue
mq = MessageQueue()
# __topics = {}
# __subscriber_offsets = {}

# Subscribe users
user1_handle = mq.subscribe("news", "user1", start_offset=0)
# __topics = {
#   "news": {
#     "messages": [],
#     "subscribers": [{"id":"user1", "queue":Q1}],
#     "retention_policy": ...
#   }
# }
# __subscriber_offsets = {
#   "news": {"user1": SubscriberOffset(offset=0)}
# }

user2_handle = mq.subscribe("news", "user2", start_offset=0)
# __topics["news"]["subscribers"] now has [user1, user2]
# __subscriber_offsets["news"] now has {user1:0, user2:0}

# Publish message
mq.publish("news", "Hello")
# 1. Create StoredMessage(content="Hello", offset=0, timestamp=T)
# 2. Add to __topics["news"]["messages"]
# 3. Put into both Q1 and Q2
# 4. Subscribers consume and commit offsets

# After subscribers process:
# __subscriber_offsets["news"]["user1"] = offset 1
# __subscriber_offsets["news"]["user2"] = offset 1

# Seek to replay
user1_handle.seek(0)
# __subscriber_offsets["news"]["user1"] = offset 0 (seek back!)

# Get lag
lag = user1_handle.get_lag()
# total_messages=1, user1.offset=0 → lag=1
```

---

## Key Concepts

### 1. Dictionary: Topics Container
- Maps topic names to topic data dictionaries
- Stores messages, subscribers, and retention policies
- Fast lookup: O(1) average

### 2. List: Subscriber Queues
- Holds all subscriber queues for a topic
- Iteration to publish to all
- O(n) to publish (n = subscribers)

### 3. Dictionary: Offset Tracker
- Maps subscriber_id to SubscriberOffset objects
- Tracks current reading position per subscriber
- Enables replay and lag calculation

### 4. StoredMessage: Message Wrapper
- Wraps message with metadata
- Includes timestamp for time-based retention
- Includes offset for position tracking

### 5. RetentionPolicy: Cleanup Rules
- Defines how long messages persist
- Automatic cleanup on publish
- Multiple retention modes

### 6. RLock: Synchronization
- Protects all mutations to `__topics` and offsets
- Prevents race conditions between threads
- Allows reentrant access

---

## Performance Analysis

### Time Complexity

```
create_topic(name, policy):   O(1)
  - Create dict and add to topics

subscribe(topic, id, offset): O(1)
  - Create queue, add to subscribers list
  - Create SubscriberOffset

publish(topic, message):      O(s + m) where
  s = subscribers to this topic
  m = messages in retention cleanup
  
  - Create StoredMessage: O(1)
  - Distribute to subscribers: O(s)
  - Cleanup expired: O(m)

get_subscriber_offset():      O(1)
  - Dictionary lookup

seek_to_offset():             O(1)
  - Update offset in dictionary

advance_subscriber_offset():  O(1)
  - Increment current_offset

get_subscriber_lag():         O(1)
  - Calculate: total_messages - current_offset

get_topic_stats():            O(m) where m = messages
  - Iterate through messages for stats
```

### Space Complexity

```
Overall:                O(t + s + m + o)
  where:
  t = number of topics
  s = total subscribers (sum of all topics)
  m = total messages in all topics
  o = total offset trackers (one per subscriber per topic)

Per Topic:
  Messages:             O(m_t) for message list
  Subscribers:          O(s_t) for subscriber list
  Offsets:              O(s_t) for offset trackers per topic

Per Subscriber:
  Queues:               O(m_s) for messages in queue per topic
  Offsets:              O(t_s) one per topic subscribed to

Storage Breakdown:
  __topics:             O(m) - all messages stored
  __subscriber_offsets: O(o) - lightweight (just integers)
  Queues:               O(m*s) - messages duplicated per subscriber
```

### Space Optimization with Retention

```
Without Retention:      O(m) = unbounded growth

With COUNT_BASED:       O(retention_count * s)
  Example: retention_count=50, 3 subscribers
  Space: 50 * 3 = 150 message copies max

With TIME_BASED:        O(messages_in_window * s)
  Example: 300 second window, 10 msgs/sec, 3 subscribers
  Space: 3000 * 3 = 9000 message copies max

With CONSUME_AND_DISCARD: O(m_slowest * s)
  Keeps only messages slowest subscriber hasn't read yet
  Most space efficient when all subscribers keep up
```

---

## Comparison with Other Designs

### Design 1: Single Shared Queue (❌ Bad)

```
Publisher → [Shared Queue] → All Subscribers
            ↓
Problem: One slow subscriber blocks all others!
No offset tracking - all subscribers move together
```

### Design 2: Our Design (✓ Good) - Per-Subscriber Queues + Offsets

```
Publisher → Queue1 → User1 (offset=5, lag=0)
         → Queue2 → User2 (offset=3, lag=2) slow
         → Queue3 → User3 (offset=10, lag=-3) fast
         
Benefits:
  ✓ Each processes independently
  ✓ Independent offset tracking per subscriber
  ✓ Can replay messages via seek()
  ✓ Can calculate lag per subscriber
  ✓ Slow subscriber doesn't block others
```

### Design 3: Database (❌ Overkill for this use case)

```
Publisher → Database ← All Subscribers
            ↓
Problem: Slower, more complex, needs cleanup
```

---

## Summary Table

| Aspect | Implementation | Benefit |
|--------|---|---|
| **Topics** | `Dict[str, Dict]` | Fast topic lookup |
| **Messages** | `List[StoredMessage]` | Metadata tracking (offset, timestamp) |
| **Subscribers** | `List[Queue]` | Publish to all at once |
| **Offsets** | `Dict[str, SubscriberOffset]` | Independent position tracking |
| **Retention** | `RetentionPolicy` | Automatic cleanup |
| **Synchronization** | RLock | Thread-safe modifications |
| **Isolation** | Per-subscriber queues | Independent processing |

---

## Real-World Analogy with Offset Tracking

Think of it like a **bank with multiple tellers**:

```
Bank (MessageQueue)
├── "Deposits" window (Topic: "transactions")
│   ├── Teller1 queue (Queue1)
│   │   Position: Customer #5 (offset=5)
│   │   Lag: 2 (2 customers ahead)
│   │
│   ├── Teller2 queue (Queue2)
│   │   Position: Customer #7 (offset=7)
│   │   Lag: 0 (all caught up)
│   │
│   └── Teller3 queue (Queue3)
│       Position: Customer #3 (offset=3)
│       Lag: 4 (4 customers ahead)
│
└── "Withdrawals" window (Topic: "withdrawals")
    └── Teller4 queue (Queue4)
        Position: Customer #8 (offset=8)
        Lag: 1

Manager publishes "New customer #9" announcement to deposits
↓
Goes into all teller queues at deposits window
↓
Teller1: offset 5→6, lag 2→1
Teller2: offset 7→8, lag 0→1 (now behind)
Teller3: offset 3→4, lag 4→3
↓
Each teller processes independently in parallel!
If Teller1 takes a break, others keep working ✓
```

This is exactly how our offset tracking works!

