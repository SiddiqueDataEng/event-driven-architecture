#!/usr/bin/env python3
"""
Event-Driven Architecture - Event Store Implementation
Implements event sourcing with CQRS pattern
"""

import json
import uuid
from datetime import datetime, timezone
from typing import Dict, List, Optional, Any, Type
from dataclasses import dataclass, asdict
from abc import ABC, abstractmethod
import logging
import sqlite3
from pathlib import Path
import asyncio
from concurrent.futures import ThreadPoolExecutor

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@dataclass
class Event:
    """Base event class"""
    event_id: str
    event_type: str
    aggregate_id: str
    aggregate_type: str
    event_data: Dict[str, Any]
    event_version: int
    timestamp: datetime
    correlation_id: Optional[str] = None
    causation_id: Optional[str] = None
    metadata: Optional[Dict[str, Any]] = None

    def to_dict(self) -> Dict:
        """Convert event to dictionary"""
        data = asdict(self)
        data['timestamp'] = self.timestamp.isoformat()
        return data

    @classmethod
    def from_dict(cls, data: Dict) -> 'Event':
        """Create event from dictionary"""
        data['timestamp'] = datetime.fromisoformat(data['timestamp'])
        return cls(**data)

# Domain Events
@dataclass
class CustomerRegisteredEvent(Event):
    """Customer registration event"""
    def __init__(self, aggregate_id: str, customer_data: Dict, correlation_id: str = None):
        super().__init__(
            event_id=str(uuid.uuid4()),
            event_type="CustomerRegistered",
            aggregate_id=aggregate_id,
            aggregate_type="Customer",
            event_data=customer_data,
            event_version=1,
            timestamp=datetime.now(timezone.utc),
            correlation_id=correlation_id
        )

@dataclass
class OrderPlacedEvent(Event):
    """Order placed event"""
    def __init__(self, aggregate_id: str, order_data: Dict, correlation_id: str = None):
        super().__init__(
            event_id=str(uuid.uuid4()),
            event_type="OrderPlaced",
            aggregate_id=aggregate_id,
            aggregate_type="Order",
            event_data=order_data,
            event_version=1,
            timestamp=datetime.now(timezone.utc),
            correlation_id=correlation_id
        )

@dataclass
class PaymentProcessedEvent(Event):
    """Payment processed event"""
    def __init__(self, aggregate_id: str, payment_data: Dict, correlation_id: str = None):
        super().__init__(
            event_id=str(uuid.uuid4()),
            event_type="PaymentProcessed",
            aggregate_id=aggregate_id,
            aggregate_type="Payment",
            event_data=payment_data,
            event_version=1,
            timestamp=datetime.now(timezone.utc),
            correlation_id=correlation_id
        )

class EventStore:
    """Event store implementation using SQLite"""
    
    def __init__(self, db_path: str = "data/eventstore.db"):
        self.db_path = db_path
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.init_database()
        self.event_handlers: Dict[str, List[callable]] = {}
    
    def init_database(self):
        """Initialize the event store database"""
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS events (
                    event_id TEXT PRIMARY KEY,
                    event_type TEXT NOT NULL,
                    aggregate_id TEXT NOT NULL,
                    aggregate_type TEXT NOT NULL,
                    event_data TEXT NOT NULL,
                    event_version INTEGER NOT NULL,
                    timestamp TEXT NOT NULL,
                    correlation_id TEXT,
                    causation_id TEXT,
                    metadata TEXT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_aggregate 
                ON events(aggregate_id, aggregate_type)
            """)
            
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_event_type 
                ON events(event_type)
            """)
            
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_timestamp 
                ON events(timestamp)
            """)
            
            # Snapshots table for performance
            conn.execute("""
                CREATE TABLE IF NOT EXISTS snapshots (
                    aggregate_id TEXT PRIMARY KEY,
                    aggregate_type TEXT NOT NULL,
                    snapshot_data TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    timestamp TEXT NOT NULL
                )
            """)
    
    def append_event(self, event: Event) -> bool:
        """Append an event to the store"""
        try:
            with sqlite3.connect(self.db_path) as conn:
                conn.execute("""
                    INSERT INTO events (
                        event_id, event_type, aggregate_id, aggregate_type,
                        event_data, event_version, timestamp, correlation_id,
                        causation_id, metadata
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    event.event_id,
                    event.event_type,
                    event.aggregate_id,
                    event.aggregate_type,
                    json.dumps(event.event_data),
                    event.event_version,
                    event.timestamp.isoformat(),
                    event.correlation_id,
                    event.causation_id,
                    json.dumps(event.metadata) if event.metadata else None
                ))
            
            # Trigger event handlers
            self._trigger_event_handlers(event)
            
            logger.info(f"Event appended: {event.event_type} for {event.aggregate_type}:{event.aggregate_id}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to append event: {e}")
            return False
    
    def get_events(self, aggregate_id: str, aggregate_type: str, from_version: int = 0) -> List[Event]:
        """Get events for an aggregate"""
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute("""
                SELECT event_id, event_type, aggregate_id, aggregate_type,
                       event_data, event_version, timestamp, correlation_id,
                       causation_id, metadata
                FROM events
                WHERE aggregate_id = ? AND aggregate_type = ? AND event_version > ?
                ORDER BY event_version
            """, (aggregate_id, aggregate_type, from_version))
            
            events = []
            for row in cursor.fetchall():
                event_data = {
                    'event_id': row[0],
                    'event_type': row[1],
                    'aggregate_id': row[2],
                    'aggregate_type': row[3],
                    'event_data': json.loads(row[4]),
                    'event_version': row[5],
                    'timestamp': datetime.fromisoformat(row[6]),
                    'correlation_id': row[7],
                    'causation_id': row[8],
                    'metadata': json.loads(row[9]) if row[9] else None
                }
                events.append(Event(**event_data))
            
            return events
    
    def get_events_by_type(self, event_type: str, limit: int = None) -> List[Event]:
        """Get events by type"""
        query = """
            SELECT event_id, event_type, aggregate_id, aggregate_type,
                   event_data, event_version, timestamp, correlation_id,
                   causation_id, metadata
            FROM events
            WHERE event_type = ?
            ORDER BY timestamp DESC
        """
        
        params = [event_type]
        if limit:
            query += " LIMIT ?"
            params.append(limit)
        
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute(query, params)
            
            events = []
            for row in cursor.fetchall():
                event_data = {
                    'event_id': row[0],
                    'event_type': row[1],
                    'aggregate_id': row[2],
                    'aggregate_type': row[3],
                    'event_data': json.loads(row[4]),
                    'event_version': row[5],
                    'timestamp': datetime.fromisoformat(row[6]),
                    'correlation_id': row[7],
                    'causation_id': row[8],
                    'metadata': json.loads(row[9]) if row[9] else None
                }
                events.append(Event(**event_data))
            
            return events
    
    def get_all_events(self, limit: int = None, offset: int = 0) -> List[Event]:
        """Get all events with pagination"""
        query = """
            SELECT event_id, event_type, aggregate_id, aggregate_type,
                   event_data, event_version, timestamp, correlation_id,
                   causation_id, metadata
            FROM events
            ORDER BY timestamp DESC
            LIMIT ? OFFSET ?
        """
        
        limit = limit or 1000  # Default limit
        
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute(query, (limit, offset))
            
            events = []
            for row in cursor.fetchall():
                event_data = {
                    'event_id': row[0],
                    'event_type': row[1],
                    'aggregate_id': row[2],
                    'aggregate_type': row[3],
                    'event_data': json.loads(row[4]),
                    'event_version': row[5],
                    'timestamp': datetime.fromisoformat(row[6]),
                    'correlation_id': row[7],
                    'causation_id': row[8],
                    'metadata': json.loads(row[9]) if row[9] else None
                }
                events.append(Event(**event_data))
            
            return events
    
    def save_snapshot(self, aggregate_id: str, aggregate_type: str, snapshot_data: Dict, version: int):
        """Save aggregate snapshot for performance"""
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("""
                INSERT OR REPLACE INTO snapshots (
                    aggregate_id, aggregate_type, snapshot_data, version, timestamp
                ) VALUES (?, ?, ?, ?, ?)
            """, (
                aggregate_id,
                aggregate_type,
                json.dumps(snapshot_data),
                version,
                datetime.now(timezone.utc).isoformat()
            ))
    
    def get_snapshot(self, aggregate_id: str, aggregate_type: str) -> Optional[Dict]:
        """Get aggregate snapshot"""
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute("""
                SELECT snapshot_data, version, timestamp
                FROM snapshots
                WHERE aggregate_id = ? AND aggregate_type = ?
            """, (aggregate_id, aggregate_type))
            
            row = cursor.fetchone()
            if row:
                return {
                    'data': json.loads(row[0]),
                    'version': row[1],
                    'timestamp': datetime.fromisoformat(row[2])
                }
            return None
    
    def register_event_handler(self, event_type: str, handler: callable):
        """Register an event handler"""
        if event_type not in self.event_handlers:
            self.event_handlers[event_type] = []
        self.event_handlers[event_type].append(handler)
        logger.info(f"Registered handler for event type: {event_type}")
    
    def _trigger_event_handlers(self, event: Event):
        """Trigger registered event handlers"""
        if event.event_type in self.event_handlers:
            for handler in self.event_handlers[event.event_type]:
                try:
                    handler(event)
                except Exception as e:
                    logger.error(f"Event handler failed for {event.event_type}: {e}")

class Aggregate(ABC):
    """Base aggregate class"""
    
    def __init__(self, aggregate_id: str):
        self.aggregate_id = aggregate_id
        self.version = 0
        self.uncommitted_events: List[Event] = []
    
    @abstractmethod
    def apply_event(self, event: Event):
        """Apply an event to the aggregate"""
        pass
    
    def raise_event(self, event: Event):
        """Raise a new event"""
        self.uncommitted_events.append(event)
        self.apply_event(event)
        self.version += 1
    
    def mark_events_as_committed(self):
        """Mark events as committed"""
        self.uncommitted_events.clear()
    
    def load_from_history(self, events: List[Event]):
        """Load aggregate from event history"""
        for event in events:
            self.apply_event(event)
            self.version = event.event_version

class Customer(Aggregate):
    """Customer aggregate"""
    
    def __init__(self, customer_id: str):
        super().__init__(customer_id)
        self.name = None
        self.email = None
        self.registration_date = None
        self.is_active = True
    
    def register(self, name: str, email: str, correlation_id: str = None):
        """Register a new customer"""
        if self.name is not None:
            raise ValueError("Customer already registered")
        
        event = CustomerRegisteredEvent(
            aggregate_id=self.aggregate_id,
            customer_data={
                'name': name,
                'email': email,
                'registration_date': datetime.now(timezone.utc).isoformat()
            },
            correlation_id=correlation_id
        )
        self.raise_event(event)
    
    def apply_event(self, event: Event):
        """Apply event to customer aggregate"""
        if event.event_type == "CustomerRegistered":
            self.name = event.event_data['name']
            self.email = event.event_data['email']
            self.registration_date = datetime.fromisoformat(event.event_data['registration_date'])

class Order(Aggregate):
    """Order aggregate"""
    
    def __init__(self, order_id: str):
        super().__init__(order_id)
        self.customer_id = None
        self.items = []
        self.total_amount = 0.0
        self.status = "pending"
        self.order_date = None
    
    def place_order(self, customer_id: str, items: List[Dict], correlation_id: str = None):
        """Place a new order"""
        if self.customer_id is not None:
            raise ValueError("Order already placed")
        
        total_amount = sum(item['quantity'] * item['unit_price'] for item in items)
        
        event = OrderPlacedEvent(
            aggregate_id=self.aggregate_id,
            order_data={
                'customer_id': customer_id,
                'items': items,
                'total_amount': total_amount,
                'order_date': datetime.now(timezone.utc).isoformat()
            },
            correlation_id=correlation_id
        )
        self.raise_event(event)
    
    def apply_event(self, event: Event):
        """Apply event to order aggregate"""
        if event.event_type == "OrderPlaced":
            self.customer_id = event.event_data['customer_id']
            self.items = event.event_data['items']
            self.total_amount = event.event_data['total_amount']
            self.order_date = datetime.fromisoformat(event.event_data['order_date'])
            self.status = "placed"

class Repository:
    """Generic repository for aggregates"""
    
    def __init__(self, event_store: EventStore):
        self.event_store = event_store
    
    def save(self, aggregate: Aggregate):
        """Save aggregate to event store"""
        for event in aggregate.uncommitted_events:
            self.event_store.append_event(event)
        aggregate.mark_events_as_committed()
    
    def get_by_id(self, aggregate_id: str, aggregate_type: str, aggregate_class: Type[Aggregate]) -> Optional[Aggregate]:
        """Get aggregate by ID"""
        # Try to get snapshot first
        snapshot = self.event_store.get_snapshot(aggregate_id, aggregate_type)
        
        if snapshot:
            # Load from snapshot and apply subsequent events
            aggregate = aggregate_class(aggregate_id)
            # In a real implementation, you'd deserialize the snapshot
            events = self.event_store.get_events(aggregate_id, aggregate_type, snapshot['version'])
        else:
            # Load from beginning
            aggregate = aggregate_class(aggregate_id)
            events = self.event_store.get_events(aggregate_id, aggregate_type)
        
        if events:
            aggregate.load_from_history(events)
            return aggregate
        
        return None

# Event Handlers (Read Model Projections)
class CustomerProjectionHandler:
    """Handler for customer read model projections"""
    
    def __init__(self):
        self.customers = {}  # In-memory store for demo
    
    def handle_customer_registered(self, event: Event):
        """Handle customer registered event"""
        customer_data = {
            'customer_id': event.aggregate_id,
            'name': event.event_data['name'],
            'email': event.event_data['email'],
            'registration_date': event.event_data['registration_date'],
            'total_orders': 0,
            'total_spent': 0.0
        }
        self.customers[event.aggregate_id] = customer_data
        logger.info(f"Customer projection updated: {event.aggregate_id}")
    
    def get_customer(self, customer_id: str) -> Optional[Dict]:
        """Get customer from read model"""
        return self.customers.get(customer_id)
    
    def get_all_customers(self) -> List[Dict]:
        """Get all customers from read model"""
        return list(self.customers.values())

class OrderProjectionHandler:
    """Handler for order read model projections"""
    
    def __init__(self):
        self.orders = {}  # In-memory store for demo
    
    def handle_order_placed(self, event: Event):
        """Handle order placed event"""
        order_data = {
            'order_id': event.aggregate_id,
            'customer_id': event.event_data['customer_id'],
            'items': event.event_data['items'],
            'total_amount': event.event_data['total_amount'],
            'order_date': event.event_data['order_date'],
            'status': 'placed'
        }
        self.orders[event.aggregate_id] = order_data
        logger.info(f"Order projection updated: {event.aggregate_id}")
    
    def get_order(self, order_id: str) -> Optional[Dict]:
        """Get order from read model"""
        return self.orders.get(order_id)
    
    def get_orders_by_customer(self, customer_id: str) -> List[Dict]:
        """Get orders by customer from read model"""
        return [order for order in self.orders.values() if order['customer_id'] == customer_id]

def main():
    """Demonstrate event-driven architecture"""
    logger.info("Starting Event-Driven Architecture Demo...")
    
    # Initialize event store
    event_store = EventStore()
    repository = Repository(event_store)
    
    # Initialize projection handlers
    customer_handler = CustomerProjectionHandler()
    order_handler = OrderProjectionHandler()
    
    # Register event handlers
    event_store.register_event_handler("CustomerRegistered", customer_handler.handle_customer_registered)
    event_store.register_event_handler("OrderPlaced", order_handler.handle_order_placed)
    
    # Create and register a customer
    customer_id = str(uuid.uuid4())
    customer = Customer(customer_id)
    customer.register("John Doe", "john.doe@email.com")
    repository.save(customer)
    
    # Create and place an order
    order_id = str(uuid.uuid4())
    order = Order(order_id)
    order.place_order(
        customer_id=customer_id,
        items=[
            {'product_id': 'PROD001', 'quantity': 2, 'unit_price': 50.0},
            {'product_id': 'PROD002', 'quantity': 1, 'unit_price': 100.0}
        ]
    )
    repository.save(order)
    
    # Query read models
    logger.info("Read Models:")
    logger.info(f"Customer: {customer_handler.get_customer(customer_id)}")
    logger.info(f"Order: {order_handler.get_order(order_id)}")
    
    # Demonstrate event replay
    logger.info("\nEvent History:")
    events = event_store.get_all_events(limit=10)
    for event in events:
        logger.info(f"{event.timestamp}: {event.event_type} - {event.aggregate_type}:{event.aggregate_id}")

if __name__ == "__main__":
    main()