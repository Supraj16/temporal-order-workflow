from datetime import datetime
from sqlalchemy import Column, String, Float, DateTime, Text, JSON
from sqlalchemy.orm import declarative_base

Base = declarative_base()

class OrderModel(Base):
    __tablename__ = "orders"
    id = Column(String, primary_key=True)
    state = Column(String, default="RECEIVED")
    address_json = Column(JSON, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

class PaymentModel(Base):
    __tablename__ = "payments"
    payment_id = Column(String, primary_key=True)
    order_id = Column(String, index=True)
    status = Column(String)
    amount = Column(Float)
    created_at = Column(DateTime, default=datetime.utcnow)

class EventModel(Base):
    __tablename__ = "events"
    id = Column(String, primary_key=True)
    order_id = Column(String, index=True)
    type = Column(String)
    payload_json = Column(JSON)
    ts = Column(DateTime, default=datetime.utcnow)