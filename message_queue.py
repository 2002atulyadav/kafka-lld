import threading
from typing import Dict, List, Callable, Union, Optional, Tuple
from collections import defaultdict
from queue import Queue
import json
import time
from dataclasses import dataclass, field
from enum import Enum


class RetentionMode(Enum):
    """Enum for retention policy modes."""
    TIME_BASED = "time_based"
    COUNT_BASED = "count_based"
    CONSUME_AND_DISCARD = "consume_and_discard"
    NO_RETENTION = "no_retention"


@dataclass
class RetentionPolicy:
    """Defines how long messages are retained in a topic."""
    mode: RetentionMode = RetentionMode.NO_RETENTION
    retention_time_seconds: Optional[int] = None  # For time-based retention
    retention_count: Optional[int] = None  # For count-based retention
    
    def is_expired(self, message_timestamp: float) -> bool:
        """Check if a message has expired based on time."""
        if self.mode != RetentionMode.TIME_BASED or self.retention_time_seconds is None:
            return False
        return (time.time() - message_timestamp) > self.retention_time_seconds


@dataclass
class StoredMessage:
    """A message stored in the topic with metadata."""
    content: 'Message'
    timestamp: float = field(default_factory=time.time)
    offset: int = 0
    
    def to_dict(self) -> dict:
        """Convert to dictionary."""
        return {
            "content": self.content.to_string(),
            "timestamp": self.timestamp,
            "offset": self.offset
        }


@dataclass
class SubscriberOffset:
    """Tracks offset information for a subscriber."""
    subscriber_id: str
    current_offset: int = 0
    
    def advance(self) -> None:
        """Move to next message."""
        self.current_offset += 1
    
    def seek(self, offset: int) -> None:
        """Seek to specific offset."""
        self.current_offset = offset


class Message:
    """
    Represents a message that can be either a string or JSON object.
    """
    
    def __init__(self, content: Union[str, dict]):
        """
        Initialize a message.
        
        Args:
            content: Either a string or dictionary (JSON)
        """
        if isinstance(content, dict):
            self.__content = content
            self.__message_type = "json"
        elif isinstance(content, str):
            self.__content = content
            self.__message_type = "string"
        else:
            raise ValueError("Message content must be either string or dict")
    
    def is_json(self) -> bool:
        """Check if message is JSON type."""
        return self.__message_type == "json"
    
    def is_string(self) -> bool:
        """Check if message is string type."""
        return self.__message_type == "string"
    
    def get_content(self) -> Union[str, dict]:
        """Get the message content."""
        return self.__content
    
    def to_string(self) -> str:
        """Convert message to string representation."""
        if self.is_json():
            return json.dumps(self.__content)
        return self.__content
    
    def __repr__(self) -> str:
        """String representation of message."""
        return f"Message(type={self.__message_type}, content={self.__content})"


class MessageQueue:
    """
    A thread-safe message queue supporting publisher-subscriber model.
    Supports both string and JSON messages, offset tracking, and message retention policies.
    """
    
    def __init__(self):
        """Initialize the message queue with topics and subscribers."""
        self.__topics: Dict[str, Dict] = {}  # topic_name -> {"messages": [], "subscribers": [], "retention": RetentionPolicy}
        self.__subscriber_offsets: Dict[str, Dict[str, SubscriberOffset]] = {}  # topic_name -> {subscriber_id -> SubscriberOffset}
        self.__lock = threading.RLock()
        self.__message_counter = 0  # Global message counter for offset assignment
    
    def create_topic(self, topic_name: str, retention_policy: Optional[RetentionPolicy] = None) -> None:
        """
        Create a new topic.
        
        Args:
            topic_name: Name of the topic to create
            retention_policy: Retention policy for this topic (default: NO_RETENTION)
        """
        with self.__lock:
            if topic_name not in self.__topics:
                self.__topics[topic_name] = {
                    "messages": [],
                    "subscribers": [],
                    "retention_policy": retention_policy or RetentionPolicy(mode=RetentionMode.NO_RETENTION)
                }
                self.__subscriber_offsets[topic_name] = {}
    
    def set_retention_policy(self, topic_name: str, retention_mode: Union[str, RetentionMode] = "no_retention",
                            retention_time_seconds: Optional[int] = None,
                            retention_count: Optional[int] = None) -> None:
        """
        Set or update retention policy for a topic.
        
        Args:
            topic_name: Name of the topic
            retention_mode: Type of retention ('time_based', 'count_based', 'consume_and_discard', 'no_retention')
            retention_time_seconds: For time-based retention, how long to keep messages
            retention_count: For count-based retention, how many messages to keep
        """
        with self.__lock:
            if topic_name not in self.__topics:
                self.create_topic(topic_name)
            
            # Convert string to enum if needed
            if isinstance(retention_mode, str):
                retention_mode = RetentionMode[retention_mode.upper()]
            
            self.__topics[topic_name]["retention_policy"] = RetentionPolicy(
                mode=retention_mode,
                retention_time_seconds=retention_time_seconds,
                retention_count=retention_count
            )
    
    def subscribe(self, topic_name: str, subscriber_id: Optional[str] = None, start_offset: int = 0) -> 'SubscriberHandle':
        """
        Subscribe to a topic.
        
        Args:
            topic_name: Name of the topic to subscribe to
            subscriber_id: Unique ID for this subscriber (auto-generated if not provided)
            start_offset: Which offset to start reading from (0 = beginning, -1 = end)
            
        Returns:
            A SubscriberHandle for message consumption
        """
        with self.__lock:
            if topic_name not in self.__topics:
                self.create_topic(topic_name)
            
            # Generate subscriber ID if not provided
            if subscriber_id is None:
                subscriber_id = f"subscriber_{len(self.__topics[topic_name]['subscribers'])}"
            
            # Create subscriber queue and offset tracker
            subscriber_queue = Queue()
            self.__topics[topic_name]["subscribers"].append({
                "id": subscriber_id,
                "queue": subscriber_queue
            })
            
            # Determine starting offset
            total_messages = len(self.__topics[topic_name]["messages"])
            if start_offset == -1:  # Start from end (latest)
                actual_offset = total_messages
            else:
                actual_offset = min(start_offset, total_messages)
            
            # Create offset tracker for this subscriber
            offset_tracker = SubscriberOffset(subscriber_id=subscriber_id, current_offset=actual_offset)
            self.__subscriber_offsets[topic_name][subscriber_id] = offset_tracker
            
            return SubscriberHandle(
                topic_name=topic_name,
                subscriber_id=subscriber_id,
                queue=subscriber_queue,
                message_queue=self
            )
    
    def publish(self, topic_name: str, message: Union[str, dict, Message]) -> None:
        """
        Publish a message to a topic.
        
        Args:
            topic_name: Name of the topic to publish to
            message: The message to publish (string, dict, or Message object)
        """
        with self.__lock:
            if topic_name not in self.__topics:
                self.create_topic(topic_name)
            
            # Convert to Message object if needed
            if not isinstance(message, Message):
                message = Message(message)
            
            # Create stored message with metadata
            stored_message = StoredMessage(content=message, offset=self.__message_counter)
            self.__message_counter += 1
            
            # Add to message history
            self.__topics[topic_name]["messages"].append(stored_message)
            
            # Send message to all subscribers
            for subscriber in self.__topics[topic_name]["subscribers"]:
                subscriber["queue"].put(stored_message)
            
            # Apply retention policy cleanup
            self.__cleanup_expired_messages(topic_name)
    
    def __cleanup_expired_messages(self, topic_name: str) -> None:
        """
        Remove expired messages based on retention policy. Must be called with lock held.
        
        Args:
            topic_name: Name of the topic to cleanup
        """
        messages = self.__topics[topic_name]["messages"]
        policy = self.__topics[topic_name]["retention_policy"]
        
        if policy.mode == RetentionMode.NO_RETENTION:
            return
        
        elif policy.mode == RetentionMode.TIME_BASED:
            # Remove messages older than retention time
            current_time = time.time()
            messages_to_keep = [
                msg for msg in messages 
                if (current_time - msg.timestamp) <= policy.retention_time_seconds
            ]
            if len(messages_to_keep) < len(messages):
                self.__topics[topic_name]["messages"] = messages_to_keep
        
        elif policy.mode == RetentionMode.COUNT_BASED:
            # Keep only last N messages
            if len(messages) > policy.retention_count:
                self.__topics[topic_name]["messages"] = messages[-policy.retention_count:]
        
        elif policy.mode == RetentionMode.CONSUME_AND_DISCARD:
            # Remove messages that all subscribers have consumed
            if self.__topics[topic_name]["subscribers"]:
                min_offset = min(
                    self.__subscriber_offsets[topic_name].get(sub["id"], SubscriberOffset("")).current_offset
                    for sub in self.__topics[topic_name]["subscribers"]
                )
                # Keep messages from min_offset onwards
                messages_to_keep = [msg for msg in messages if msg.offset >= min_offset]
                if len(messages_to_keep) < len(messages):
                    self.__topics[topic_name]["messages"] = messages_to_keep
    
    def get_message_at_offset(self, topic_name: str, offset: int) -> Optional[StoredMessage]:
        """
        Get a specific message by offset.
        
        Args:
            topic_name: Name of the topic
            offset: Message offset (0-based index in topic message history)
            
        Returns:
            StoredMessage or None if offset out of range
        """
        with self.__lock:
            if topic_name not in self.__topics:
                return None
            
            messages = self.__topics[topic_name]["messages"]
            if 0 <= offset < len(messages):
                return messages[offset]
            return None
    
    def get_subscriber_offset(self, subscriber_id: str, topic_name: str) -> int:
        """
        Get current offset for a subscriber.
        
        Args:
            subscriber_id: ID of the subscriber
            topic_name: Name of the topic
            
        Returns:
            Current offset of the subscriber
        """
        with self.__lock:
            if topic_name in self.__subscriber_offsets and subscriber_id in self.__subscriber_offsets[topic_name]:
                return self.__subscriber_offsets[topic_name][subscriber_id].current_offset
            return 0
    
    def seek_to_offset(self, subscriber_id: str, topic_name: str, offset: int) -> bool:
        """
        Seek a subscriber to a specific offset (for replaying messages).
        
        Args:
            subscriber_id: ID of the subscriber
            topic_name: Name of the topic
            offset: Offset to seek to
            
        Returns:
            True if successful, False if subscriber/topic not found
        """
        with self.__lock:
            if topic_name not in self.__subscriber_offsets or subscriber_id not in self.__subscriber_offsets[topic_name]:
                return False
            
            total_messages = len(self.__topics[topic_name]["messages"])
            # Clamp offset to valid range
            valid_offset = max(0, min(offset, total_messages))
            self.__subscriber_offsets[topic_name][subscriber_id].seek(valid_offset)
            return True
    
    def advance_subscriber_offset(self, subscriber_id: str, topic_name: str) -> None:
        """
        Advance subscriber offset (called after message consumption).
        
        Args:
            subscriber_id: ID of the subscriber
            topic_name: Name of the topic
        """
        with self.__lock:
            if topic_name in self.__subscriber_offsets and subscriber_id in self.__subscriber_offsets[topic_name]:
                self.__subscriber_offsets[topic_name][subscriber_id].advance()
    
    def get_subscriber_lag(self, subscriber_id: str, topic_name: str) -> int:
        """
        Get subscriber lag (how many messages behind the latest).
        
        Args:
            subscriber_id: ID of the subscriber
            topic_name: Name of the topic
            
        Returns:
            Number of messages the subscriber is behind
        """
        with self.__lock:
            if topic_name not in self.__subscriber_offsets:
                return 0
            
            total_messages = len(self.__topics[topic_name]["messages"])
            if subscriber_id in self.__subscriber_offsets[topic_name]:
                current_offset = self.__subscriber_offsets[topic_name][subscriber_id].current_offset
                return max(0, total_messages - current_offset)
            return total_messages
    
    def get_message_count(self, topic_name: str) -> int:
        """
        Get total number of messages in a topic.
        
        Args:
            topic_name: Name of the topic
            
        Returns:
            Number of messages currently in topic
        """
        with self.__lock:
            if topic_name not in self.__topics:
                return 0
            return len(self.__topics[topic_name]["messages"])
    
    def get_topics(self) -> List[str]:
        """
        Get list of all topics.
        
        Returns:
            List of topic names
        """
        with self.__lock:
            return list(self.__topics.keys())
    
    def get_subscriber_count(self, topic_name: str) -> int:
        """
        Get number of subscribers for a topic.
        
        Args:
            topic_name: Name of the topic
            
        Returns:
            Number of subscribers for the topic
        """
        with self.__lock:
            if topic_name not in self.__topics:
                return 0
            return len(self.__topics[topic_name]["subscribers"])
    
    def get_topic_stats(self, topic_name: str) -> dict:
        """
        Get detailed statistics for a topic.
        
        Args:
            topic_name: Name of the topic
            
        Returns:
            Dictionary with topic statistics
        """
        with self.__lock:
            if topic_name not in self.__topics:
                return {}
            
            topic_data = self.__topics[topic_name]
            policy = topic_data["retention_policy"]
            
            return {
                "topic_name": topic_name,
                "total_messages": len(topic_data["messages"]),
                "subscriber_count": len(topic_data["subscribers"]),
                "retention_policy": {
                    "mode": policy.mode.value,
                    "retention_time_seconds": policy.retention_time_seconds,
                    "retention_count": policy.retention_count
                },
                "total_size_bytes": sum(len(msg.content.to_string().encode()) for msg in topic_data["messages"])
            }


class SubscriberHandle:
    """Handle for a subscriber to interact with the message queue."""
    
    def __init__(self, topic_name: str, subscriber_id: str, queue: Queue, message_queue: MessageQueue):
        """Initialize subscriber handle."""
        self.topic_name = topic_name
        self.subscriber_id = subscriber_id
        self.queue = queue
        self.message_queue = message_queue
    
    def get_offset(self) -> int:
        """Get current offset."""
        return self.message_queue.get_subscriber_offset(self.subscriber_id, self.topic_name)
    
    def get_lag(self) -> int:
        """Get current lag."""
        return self.message_queue.get_subscriber_lag(self.subscriber_id, self.topic_name)
    
    def seek(self, offset: int) -> bool:
        """Seek to offset."""
        return self.message_queue.seek_to_offset(self.subscriber_id, self.topic_name, offset)
    
    def commit_offset(self) -> None:
        """Commit current offset."""
        self.message_queue.advance_subscriber_offset(self.subscriber_id, self.topic_name)


class Subscriber:
    """
    A subscriber that listens to messages from a topic.
    Runs in parallel using a separate thread.
    Supports offset tracking and message replay.
    """
    
    def __init__(self, name: str, subscriber_handle: SubscriberHandle, 
                 callback: Callable[[Message], None] = None):
        """
        Initialize a subscriber.
        
        Args:
            name: Name of the subscriber
            subscriber_handle: SubscriberHandle from MessageQueue.subscribe()
            callback: Optional callback function to process messages
        """
        self.name = name
        self.subscriber_handle = subscriber_handle
        self.callback = callback or self._default_callback
        self.running = False
        self.thread = None
    
    def _default_callback(self, message: Message) -> None:
        """Default callback that prints the message."""
        if message.is_json():
            print(f"[{self.name}] Received JSON: {json.dumps(message.get_content(), indent=2)}")
        else:
            print(f"[{self.name}] Received String: {message.get_content()}")
    
    def start(self) -> None:
        """Start listening to messages in a separate thread."""
        if not self.running:
            self.running = True
            self.thread = threading.Thread(target=self._listen, daemon=True)
            self.thread.start()
            print(f"[{self.name}] Subscriber started (offset: {self.subscriber_handle.get_offset()})")
    
    def _listen(self) -> None:
        """Listen for messages in a loop."""
        while self.running:
            try:
                # Get message from queue with timeout to allow for graceful shutdown
                stored_message = self.subscriber_handle.queue.get(timeout=1)
                if stored_message is None:  # Sentinel value to stop listening
                    break
                
                message = stored_message.content
                self.callback(message)
                self.subscriber_handle.commit_offset()
                
            except:
                # Timeout - continue listening
                continue
    
    def stop(self) -> None:
        """Stop listening to messages."""
        if self.running:
            self.running = False
            self.subscriber_handle.queue.put(None)  # Send sentinel value
            if self.thread:
                self.thread.join(timeout=2)
            print(f"[{self.name}] Subscriber stopped (final offset: {self.subscriber_handle.get_offset()})")
    
    def seek(self, offset: int) -> bool:
        """
        Seek to a specific offset (replay messages from that point).
        
        Args:
            offset: Offset to seek to
            
        Returns:
            True if successful
        """
        result = self.subscriber_handle.seek(offset)
        if result:
            print(f"[{self.name}] Sought to offset {offset}")
        return result
    
    def get_lag(self) -> int:
        """Get subscriber lag."""
        return self.subscriber_handle.get_lag()
    
    def get_offset(self) -> int:
        """Get current offset."""
        return self.subscriber_handle.get_offset()


class Publisher:
    """
    A publisher that publishes messages to topics.
    """
    
    def __init__(self, name: str, message_queue: MessageQueue):
        """
        Initialize a publisher.
        
        Args:
            name: Name of the publisher
            message_queue: The MessageQueue instance to publish to
        """
        self.name = name
        self.message_queue = message_queue
    
    def publish(self, topic_name: str, message: Union[str, dict]) -> None:
        """
        Publish a message to a topic.
        
        Args:
            topic_name: Name of the topic
            message: The message to publish (string or dict)
        """
        self.message_queue.publish(topic_name, message)
        if isinstance(message, dict):
            print(f"[{self.name}] Published JSON to '{topic_name}': {json.dumps(message)}")
        else:
            print(f"[{self.name}] Published String to '{topic_name}': {message}")


# Example usage
if __name__ == "__main__":
    import time
    
    # Create message queue
    mq = MessageQueue()
    
    # Create topics with retention policies
    mq.create_topic("news", RetentionPolicy(mode=RetentionMode.COUNT_BASED, retention_count=50))
    mq.create_topic("events", RetentionPolicy(mode=RetentionMode.TIME_BASED, retention_time_seconds=300))
    
    # Create publishers
    news_publisher = Publisher("NewsPublisher", mq)
    events_publisher = Publisher("EventsPublisher", mq)
    
    # Create subscribers with offset tracking
    print("=== SUBSCRIBING TO TOPICS ===")
    subscriber1_handle = mq.subscribe("news", subscriber_id="user1", start_offset=0)
    subscriber1 = Subscriber("User1", subscriber1_handle)
    
    subscriber2_handle = mq.subscribe("news", subscriber_id="user2", start_offset=0)
    subscriber2 = Subscriber("User2", subscriber2_handle)
    
    subscriber3_handle = mq.subscribe("events", subscriber_id="user3", start_offset=0)
    subscriber3 = Subscriber("User3", subscriber3_handle)
    
    # Start subscribers (running in parallel)
    subscriber1.start()
    subscriber2.start()
    subscriber3.start()
    
    # Give time for threads to start
    time.sleep(0.5)
    
    # Publish string messages
    print("\n=== PUBLISHING STRING MESSAGES ===")
    news_publisher.publish("news", "Breaking News: Python is awesome!")
    news_publisher.publish("news", "Update: New version released!")
    
    # Publish JSON messages
    print("\n=== PUBLISHING JSON MESSAGES ===")
    events_publisher.publish("events", {
        "event_type": "user_login",
        "user_id": 123,
        "timestamp": "2025-12-18T10:30:00Z"
    })
    
    events_publisher.publish("events", {
        "event_type": "purchase",
        "user_id": 456,
        "amount": 99.99,
        "product": "Premium Subscription"
    })
    
    # Publish mixed messages to news topic
    print("\n=== PUBLISHING MIXED MESSAGES ===")
    news_publisher.publish("news", {
        "title": "Technology Update",
        "content": "New features released",
        "priority": "high"
    })
    
    # Give subscribers time to process messages
    time.sleep(1)
    
    # Print statistics and offsets
    print("\n=== MESSAGE QUEUE STATISTICS ===")
    print(f"Topics: {mq.get_topics()}")
    print(f"Subscribers for 'news': {mq.get_subscriber_count('news')}")
    print(f"Subscribers for 'events': {mq.get_subscriber_count('events')}")
    
    print("\n=== TOPIC STATISTICS ===")
    print("News topic stats:", mq.get_topic_stats("news"))
    print("Events topic stats:", mq.get_topic_stats("events"))
    
    print("\n=== SUBSCRIBER OFFSETS ===")
    print(f"User1 offset: {subscriber1.get_offset()}, lag: {subscriber1.get_lag()}")
    print(f"User2 offset: {subscriber2.get_offset()}, lag: {subscriber2.get_lag()}")
    print(f"User3 offset: {subscriber3.get_offset()}, lag: {subscriber3.get_lag()}")
    
    # Demonstrate offset seeking (replay messages)
    print("\n=== DEMONSTRATING OFFSET REPLAY ===")
    print("User1 seeking to offset 0 to replay all messages...")
    subscriber1.seek(0)
    
    # Publish one more message
    time.sleep(0.5)
    news_publisher.publish("news", "Late breaking news!")
    
    # Give time for processing
    time.sleep(1)
    
    print("\n=== FINAL OFFSETS ===")
    print(f"User1 final offset: {subscriber1.get_offset()}")
    print(f"User2 final offset: {subscriber2.get_offset()}")
    print(f"User3 final offset: {subscriber3.get_offset()}")
    
    # Stop subscribers
    subscriber1.stop()
    subscriber2.stop()
    subscriber3.stop()
    
    print("\n✅ Demo completed successfully!")

