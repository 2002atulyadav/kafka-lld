# Message Queue Data Structure - Deep Dive

## Overview

The Message Queue uses a specific data structure to manage topics and distribute messages to subscribers. Let's break it down step by step.

---

## Core Data Structure

```python
self.__topics: Dict[str, List[Queue]] = defaultdict(list)
```

This is the **heart** of the message queue. Let's understand what it means:

| Component | Meaning |
|-----------|---------|
| `Dict[str, List[Queue]]` | Dictionary mapping string (topic name) to list of queues |
| `str` | Topic name (e.g., "news", "events", "sports") |
| `List[Queue]` | List of subscriber queues for that topic |
| `Queue` | Each subscriber gets their own queue to receive messages |

---

## Visual Representation

### Initial State (Empty)

```
MessageQueue
└── __topics: {} (empty dictionary)
```

---

### After Creating Topic "news"

```python
mq.create_topic("news")
```

```
MessageQueue
└── __topics: {
      "news": []  (empty list of subscribers)
    }
```

The dictionary now has a "news" key with an empty list of queues.

---

### After Subscribing 3 Users to "news"

```python
queue1 = mq.subscribe("news")  # User 1 subscribes
queue2 = mq.subscribe("news")  # User 2 subscribes
queue3 = mq.subscribe("news")  # User 3 subscribes
```

```
MessageQueue
└── __topics: {
      "news": [
        Queue(User1),
        Queue(User2),
        Queue(User3)
      ]
    }
```

Now we have 3 separate Queue objects, each for a different subscriber.

---

### After Subscribing to Multiple Topics

```python
mq.create_topic("news")
mq.create_topic("events")

user1_news_queue = mq.subscribe("news")      # User1 -> news
user2_news_queue = mq.subscribe("news")      # User2 -> news
user3_events_queue = mq.subscribe("events")  # User3 -> events
```

```
MessageQueue
└── __topics: {
      "news": [
        Queue(User1),
        Queue(User2)
      ],
      "events": [
        Queue(User3)
      ]
    }
```

---

## Publishing Messages - Step by Step

### Step 1: Publisher Publishes to "news"

```python
publisher.publish("news", "Breaking News!")
```

### Step 2: MessageQueue.publish() is called

```python
def publish(self, topic_name: str, message: Union[str, dict, Message]) -> None:
    with self.__lock:
        # Convert to Message object
        if not isinstance(message, Message):
            message = Message(message)
        
        # Get all subscriber queues for this topic
        for subscriber_queue in self.__topics[topic_name]:
            subscriber_queue.put(message)  # Send message to each subscriber
```

### Step 3: Message Distribution

When publishing "Breaking News!" to topic "news":

```
Publisher sends: "Breaking News!"
                    ↓
            MessageQueue.publish()
                    ↓
        Gets self.__topics["news"]
                    ↓
        Finds: [Queue(User1), Queue(User2)]
                    ↓
        ┌───────────┴───────────┐
        ↓                       ↓
    Queue(User1)          Queue(User2)
    ┌─────────┐           ┌─────────┐
    │Message 1│           │Message 1│
    └─────────┘           └─────────┘
        ↓                       ↓
    User1 receives        User2 receives
    (in their thread)     (in their thread)
```

**Key Point:** Same message goes to **all subscribers** of that topic simultaneously!

---

## Data Flow Diagram

### Complete Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    MESSAGE QUEUE SYSTEM                     │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  Publishers                  MessageQueue                   │
│  ┌──────────────┐           ┌──────────────────────────┐   │
│  │NewsPublisher │───┐       │  __topics                │   │
│  └──────────────┘   │       │  {                       │   │
│                     │       │    "news": [            │   │
│  ┌──────────────┐   ├──────→│      Queue1 → User1     │   │
│  │EventPublisher│───┤       │      Queue2 → User2     │   │
│  └──────────────┘   │       │    ],                  │   │
│                     │       │    "events": [          │   │
│                     └──────→│      Queue3 → User3     │   │
│                             │    ]                   │   │
│                             │  }                      │   │
│                             └──────────────────────────┘   │
│                                                             │
│  Subscribers (running in parallel threads)                │
│  ┌────────────────┐  ┌────────────────┐  ┌──────────────┐ │
│  │  User1 Thread  │  │  User2 Thread  │  │  User3 Thread│ │
│  │  (listens to   │  │  (listens to   │  │  (listens to │ │
│  │   Queue1)      │  │   Queue2)      │  │   Queue3)    │ │
│  └────────────────┘  └────────────────┘  └──────────────┘ │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## How Queue Works Per Subscriber

### Subscriber's Perspective

```python
class Subscriber:
    def __init__(self, name: str, queue: Queue):
        self.queue = queue  # Their personal queue
    
    def _listen(self):
        while self.running:
            message = self.queue.get(timeout=1)  # Wait for message
            print(f"Received: {message}")
```

### Queue Internal Structure (for one Subscriber)

```
User1's Queue:
┌──────────────────────────────┐
│ FIFO Message Buffer          │
├──────────────────────────────┤
│ [0] Message("Breaking News!")│
│ [1] Message("Update v2")     │
│ [2] Message("New feature")   │
│ [3] (empty - waiting)        │
└──────────────────────────────┘
     ↑
  User1 gets from here
  (one at a time, in order)
```

---

## Complete Example with Data Structure

### Setup Phase

```python
mq = MessageQueue()
mq.create_topic("news")
mq.create_topic("sports")
```

**Data Structure:**
```
__topics = {
    "news": [],
    "sports": []
}
```

### Subscription Phase

```python
user1_news = mq.subscribe("news")
user2_news = mq.subscribe("news")
user3_sports = mq.subscribe("sports")
```

**Data Structure:**
```
__topics = {
    "news": [
        Queue1 (for user1),
        Queue2 (for user2)
    ],
    "sports": [
        Queue3 (for user3)
    ]
}
```

### Publishing Phase 1: Publish to "news"

```python
mq.publish("news", "Breaking News!")
```

**Process:**
1. Get `__topics["news"]` → `[Queue1, Queue2]`
2. Put "Breaking News!" into Queue1
3. Put "Breaking News!" into Queue2

**Data Structure (Queue Contents):**
```
Queue1 (User1): ["Breaking News!"]
Queue2 (User2): ["Breaking News!"]
Queue3 (User3): []
```

**User Activity:**
```
User1 → receives "Breaking News!" from Queue1
User2 → receives "Breaking News!" from Queue2
User3 → still waiting (no message on sports)
```

### Publishing Phase 2: Publish to "sports"

```python
mq.publish("sports", "Goal scored!")
```

**Process:**
1. Get `__topics["sports"]` → `[Queue3]`
2. Put "Goal scored!" into Queue3

**Data Structure (Queue Contents):**
```
Queue1 (User1): []
Queue2 (User2): []
Queue3 (User3): ["Goal scored!"]
```

**User Activity:**
```
User1 → idle
User2 → idle
User3 → receives "Goal scored!" from Queue3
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

### Parallel Processing

```
All subscribers process independently:

Queue1: [Msg1, Msg2, Msg3] → User1 Thread (processes)
Queue2: [Msg1, Msg2]       → User2 Thread (processes)
Queue3: []                 → User3 Thread (waiting)

All threads run simultaneously! ✓
```

---

## Memory Layout

### Physical Memory View

```
MessageQueue Object:
┌─────────────────────────────────────────┐
│ __topics (Dict)                         │
│  ├─ "news" (String) ──→ [Q1, Q2]       │
│  │                       │    │         │
│  │                       ↓    ↓         │
│  │                      Queue Queue     │
│  │                      │Msg│ │Msg│     │
│  │                      │   │ │   │     │
│  │                                     │
│  └─ "sports" (String) ──→ [Q3]        │
│                            │           │
│                            ↓           │
│                           Queue        │
│                           │Msg│        │
│                                       │
│ __lock (RLock)                       │
└─────────────────────────────────────────┘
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

## Example Code Walkthrough

```python
# Create queue
mq = MessageQueue()
# __topics = {}

# Subscribe user
q = mq.subscribe("news")
# __topics = {"news": [Queue1]}

# Subscribe another user
q2 = mq.subscribe("news")
# __topics = {"news": [Queue1, Queue2]}

# Publish message
mq.publish("news", "Hello")
# For each queue in __topics["news"]:
#   - Put "Hello" into Queue1
#   - Put "Hello" into Queue2

# Subscribers receive
# User1 gets message from Queue1
# User2 gets message from Queue2 (simultaneously in parallel threads)
```

---

## Key Concepts

### 1. Dictionary (Topics Container)
- Maps topic names to lists of queues
- Fast lookup: O(1) average
- Supports dynamic topics

### 2. List (Subscribers Container)
- Holds all subscriber queues for a topic
- Allows iteration to publish to all
- O(n) to publish (n = subscribers)

### 3. Queue (Message Buffer)
- Thread-safe message passing
- FIFO (First In, First Out)
- Blocking get/put operations
- One queue per subscriber

### 4. RLock (Synchronization)
- Protects modifications to `__topics`
- Prevents race conditions
- Allows reentrant access

---

## Performance Analysis

### Time Complexity

```
create_topic(name):     O(1)
  - Just add to dictionary

subscribe(topic):       O(1)
  - Create queue and append to list

publish(topic, msg):    O(s) where s = number of subscribers
  - Iterate through all subscriber queues
  - Put message in each queue: O(1) per queue

get_topics():           O(t) where t = number of topics
  - Return list of all topic names

get_subscriber_count(): O(1)
  - Get length of list
```

### Space Complexity

```
Overall:                O(t + s + m)
  where:
  t = number of topics
  s = total subscribers (sum of all topics)
  m = total messages in all queues

Per Topic:              O(s_t) for subscribers
Per Subscriber:         O(m_s) for messages in queue
```

---

## Comparison with Other Designs

### Design 1: Single Shared Queue (❌ Bad)

```
Publisher → [Shared Queue] → All Subscribers
            ↓
Problem: One slow subscriber blocks all others!
```

### Design 2: Our Design with Per-Subscriber Queues (✓ Good)

```
Publisher → Queue1 → User1 (fast)
         → Queue2 → User2 (slow)
         → Queue3 → User3 (medium)
         
Benefit: Each processes independently!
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
| **Topics** | `Dict[str, ...]` | Fast topic lookup |
| **Subscribers** | `List[Queue]` | Publish to all at once |
| **Messages** | `Queue` per subscriber | Independent processing |
| **Synchronization** | RLock | Thread-safe modifications |
| **Isolation** | Separate queues | No subscriber interference |

---

## Real-World Analogy

Think of it like a **post office**:

```
Post Office (MessageQueue)
├── "Package to NY" window (Topic: "news")
│   ├── Recipient 1 mailbox (Queue1)
│   ├── Recipient 2 mailbox (Queue2)
│
└── "Package to LA" window (Topic: "events")
    └── Recipient 3 mailbox (Queue3)

Postman publishes package to a window
↓
Package goes to all mailboxes at that window
↓
Each recipient collects from their mailbox (independently, in parallel)
```

This is exactly how our data structure works!
