import datetime
from sqlalchemy import Column, Integer, String, DateTime, ForeignKey, UniqueConstraint, func
from sqlalchemy.orm import declarative_base

Base = declarative_base()

class Rule(Base):
    __tablename__ = "rules"
    
    rule_id = Column(Integer, primary_key=True, autoincrement=True)
    keyword = Column(String, nullable=False)
    dm_message = Column(String, nullable=False)
    created_at = Column(DateTime, default=datetime.datetime.utcnow, nullable=False)

class ProcessedEvent(Base):
    __tablename__ = "processed_events"
    
    event_id = Column(String, primary_key=True)
    event_type = Column(String, nullable=False)
    received_at = Column(DateTime, default=datetime.datetime.utcnow, nullable=False)

class Comment(Base):
    __tablename__ = "comments"
    
    comment_id = Column(String, primary_key=True)
    post_id = Column(String, nullable=False)
    user_id = Column(String, nullable=False)
    username = Column(String, nullable=False)
    text = Column(String, nullable=False)
    created_at = Column(DateTime, nullable=False)
    deleted_at = Column(DateTime, nullable=True)

class DMSend(Base):
    __tablename__ = "dm_sends"
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    rule_id = Column(Integer, ForeignKey("rules.rule_id"), nullable=False)
    user_id = Column(String, nullable=False)
    comment_id = Column(String, ForeignKey("comments.comment_id"), nullable=False)
    idempotency_key = Column(String, unique=True, nullable=False)
    status = Column(String, nullable=False, default="pending")  # pending, queued, delivered, failed
    dm_id = Column(String, nullable=True)
    attempt_count = Column(Integer, nullable=False, default=0)
    next_retry_at = Column(DateTime, default=datetime.datetime.utcnow, nullable=False)
    created_at = Column(DateTime, default=datetime.datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.datetime.utcnow, onupdate=datetime.datetime.utcnow, nullable=False)
    
    __table_args__ = (
        UniqueConstraint("rule_id", "user_id", name="uq_rule_user"),
    )

class StatsCounter(Base):
    __tablename__ = "stats_counters"
    
    key = Column(String, primary_key=True)
    value = Column(Integer, nullable=False, default=0)
