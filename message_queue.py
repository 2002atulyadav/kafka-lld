import threading
from typing import Dict, List, Callable, Union
from collections import defaultdict
from queue import Queue
import json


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
    Supports both string and JSON messages.
    """
    
    def __init__(self):
        """Initialize the message queue with topics and subscribers."""
        self.__topics: Dict[str, List[Queue]] = defaultdict(list)
        self.__lock = threading.RLock()
    
    def create_topic(self, topic_name: str) -> None:
        """
        Create a new topic.
        
        Args:
            topic_name: Name of the topic to create
        """
        with self.__lock:
            if topic_name not in self.__topics:
                self.__topics[topic_name] = []
    
    def subscribe(self, topic_name: str) -> Queue:
        """
        Subscribe to a topic.
        
        Args:
            topic_name: Name of the topic to subscribe to
            
        Returns:
            A Queue object that will receive messages published to this topic
        """
        with self.__lock:
            if topic_name not in self.__topics:
                self.create_topic(topic_name)
            
            # Create a queue for this subscriber
            subscriber_queue = Queue()
            self.__topics[topic_name].append(subscriber_queue)
            return subscriber_queue
    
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
            
            # Send message to all subscribers of this topic
            for subscriber_queue in self.__topics[topic_name]:
                subscriber_queue.put(message)
    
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
            return len(self.__topics.get(topic_name, []))


class Subscriber:
    """
    A subscriber that listens to messages from a topic.
    Runs in parallel using a separate thread.
    """
    
    def __init__(self, name: str, queue: Queue, callback: Callable[[Message], None] = None):
        """
        Initialize a subscriber.
        
        Args:
            name: Name of the subscriber
            queue: The message queue to receive messages from
            callback: Optional callback function to process messages
        """
        self.name = name
        self.queue = queue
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
            print(f"[{self.name}] Subscriber started")
    
    def _listen(self) -> None:
        """Listen for messages in a loop."""
        while self.running:
            try:
                # Get message from queue with timeout to allow for graceful shutdown
                message = self.queue.get(timeout=1)
                if message is None:  # Sentinel value to stop listening
                    break
                self.callback(message)
            except:
                # Timeout - continue listening
                continue
    
    def stop(self) -> None:
        """Stop listening to messages."""
        if self.running:
            self.running = False
            self.queue.put(None)  # Send sentinel value
            if self.thread:
                self.thread.join(timeout=2)
            print(f"[{self.name}] Subscriber stopped")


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
    
    # Create topics
    mq.create_topic("news")
    mq.create_topic("events")
    
    # Create publishers
    news_publisher = Publisher("NewsPublisher", mq)
    events_publisher = Publisher("EventsPublisher", mq)
    
    # Create subscribers
    subscriber1_queue = mq.subscribe("news")
    subscriber1 = Subscriber("User1", subscriber1_queue)
    
    subscriber2_queue = mq.subscribe("news")
    subscriber2 = Subscriber("User2", subscriber2_queue)
    
    subscriber3_queue = mq.subscribe("events")
    subscriber3 = Subscriber("User3", subscriber3_queue)
    
    # Start subscribers (running in parallel)
    subscriber1.start()
    subscriber2.start()
    subscriber3.start()
    
    # Give time for threads to start
    time.sleep(0.5)
    
    # Publish string messages
    print("=== Publishing String Messages ===")
    news_publisher.publish("news", "Breaking News: Python is awesome!")
    news_publisher.publish("news", "Update: New version released!")
    
    # Publish JSON messages
    print("\n=== Publishing JSON Messages ===")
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
    print("\n=== Publishing Mixed Messages ===")
    news_publisher.publish("news", {
        "title": "Technology Update",
        "content": "New features released",
        "priority": "high"
    })
    
    # Give subscribers time to process messages
    time.sleep(1)
    
    # Print statistics
    print("\n--- Message Queue Statistics ---")
    print(f"Topics: {mq.get_topics()}")
    print(f"Subscribers for 'news': {mq.get_subscriber_count('news')}")
    print(f"Subscribers for 'events': {mq.get_subscriber_count('events')}")
    
    # Stop subscribers
    subscriber1.stop()
    subscriber2.stop()
    subscriber3.stop()
