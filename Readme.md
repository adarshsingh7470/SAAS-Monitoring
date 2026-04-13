# MonitorLite — Spec-Driven Development Guide

This file is the single source of truth for building this project. Every Claude session MUST read this file first and follow it exactly.

## What We're Building

A lightweight observability & monitoring platform (like Datadog/New Relic) for small-mid businesses. SaaS model with per-host pricing.

---

## Non-Negotiable Rules

These rules MUST be followed in every session. No exceptions.

1. **Separate ingestion and backend** — Two distinct FastAPI services. Ingestion handles high-throughput agent data. Backend handles user/dashboard APIs.
2. **Always use Redis queue** — Agent data hits Ingestion API → Redis → Celery workers. Never write directly to storage from ingestion. Never write directly to storage from backend API.
3. **Metrics go to TimescaleDB** — All time-series metrics are written to TimescaleDB (PostgreSQL extension) by workers. Prometheus is used ONLY for internal infrastructure monitoring, NOT as application metrics storage. See "Metrics Storage Architecture" section.
4. **Services in PostgreSQL** — Service status, events, metadata go to PostgreSQL. Follow the service state machine defined below.
5. **Logs in Loki** — All log data goes to Grafana Loki. Not PostgreSQL. Not files.
6. **Start simple, scale later** — No premature optimization. Get it working first. But follow the architecture correctly from day one.
7. **One feature per session** — Each Claude conversation builds exactly one component. Don't scope-creep.
8. **Stateless services** — Ingestion, backend, and workers must be stateless. All state lives in PostgreSQL, TimescaleDB, Loki, or Redis. This enables horizontal scaling.
9. **Tenant isolation everywhere** — Every DB query, every metrics query, every log query MUST be scoped by project_id. No cross-tenant data leaks.

---

## Architecture

```
Go Monitoring Agent
   ├── System Metrics (CPU/RAM/Disk/Network)
   ├── Service Monitoring (systemd/docker/processes/HTTP/ports)
   ├── Log Collection
   ↓
NGINX API Gateway (routing, SSL, rate limiting)
   ↓
Ingestion Service (FastAPI, port 8001) — high-throughput, validates + queues
   ↓
Redis Queue (temporary buffer — designed for future Kafka migration)
   ↓
Celery Workers (stateless, horizontally scalable)
   ├── Metrics → TimescaleDB (hypertable: host_metrics)
   ├── Logs → Loki (HTTP push API)
   ├── Services → PostgreSQL (upsert + state machine events)
   └── Alert Evaluation → PostgreSQL (alert_incidents) → Notification dispatch
   ↓
Backend API (FastAPI, port 8000) — user-facing, reads from storage
   ↓
Frontend (React + TailwindCSS + Recharts)
```

### Why This Architecture

- **TimescaleDB instead of Prometheus for app metrics**: Prometheus is pull-based — it scrapes targets. Pushing metrics via Pushgateway is an anti-pattern at scale (single point of failure, no multi-tenant label enforcement, stale metrics). TimescaleDB is purpose-built for time-series writes, supports SQL queries, automatic data retention, and continuous aggregates for downsampling. It runs as a PostgreSQL extension, so no new infrastructure.
- **Prometheus kept for internal use only**: Prometheus still scrapes NGINX, Redis, PostgreSQL, and application `/metrics` endpoints for internal health monitoring. It does NOT store application metrics sent by agents.
- **Redis as temporary queue**: MVP uses Redis lists. The system is designed so workers consume from an abstracted queue interface, making future Kafka migration a config change, not a rewrite.

---

## Technology Stack

| Component         | Technology                        | Purpose                                      |
|-------------------|-----------------------------------|----------------------------------------------|
| Agent             | Go + gopsutil + Docker SDK        | Collect metrics/services/logs from hosts     |
| API Gateway       | NGINX                             | Routing, SSL, rate limiting                  |
| Ingestion API     | FastAPI                           | Receive agent data (high traffic)            |
| Backend API       | FastAPI                           | User + dashboard APIs                        |
| Queue             | Redis (MVP) → Kafka (future)      | Buffer between ingestion and storage         |
| Workers           | Celery (Python)                   | Process queued data into storage             |
| Metrics Storage   | TimescaleDB (PostgreSQL extension) | Time-series metrics with automatic retention |
| Log Storage       | Grafana Loki                      | Centralized logs                             |
| Core Database     | PostgreSQL                        | Users, projects, hosts, services, alerts, billing |
| Internal Monitoring | Prometheus                      | Scrape NGINX/Redis/PG health metrics         |
| Frontend          | React.js + TailwindCSS + Recharts | Dashboard UI                                 |
| AI                | Claude API                        | Root cause analysis, fix suggestions         |
| DevOps            | Docker, GitHub Actions, Terraform | CI/CD, infrastructure                        |

---

## Metrics Storage Architecture

### Why TimescaleDB (Not Prometheus)

Prometheus is pull-based. It scrapes exporters. The Pushgateway workaround has critical flaws:
- Single point of failure
- No multi-tenancy (any label can be overwritten)
- Stale metrics linger until manually purged
- Not designed for high-cardinality write workloads

TimescaleDB solves all of these:
- Accepts direct INSERT from workers (push model, matches our architecture)
- Native multi-tenancy via project_id/host_id columns
- Automatic chunk management and data retention policies
- Continuous aggregates for downsampling (raw → hourly → daily)
- Standard SQL queries from the backend API (no PromQL translation layer)
- Runs as a PostgreSQL extension (same infra, same backups)

### Metrics Hypertable Schema

```sql
-- TimescaleDB hypertable for raw metrics
CREATE TABLE host_metrics (
    time        TIMESTAMPTZ NOT NULL,
    host_id     UUID NOT NULL,
    project_id  UUID NOT NULL,
    metric_name VARCHAR(64) NOT NULL,   -- cpu_percent, memory_percent, etc.
    value       DOUBLE PRECISION NOT NULL
);

-- Convert to hypertable (chunks by time, 1-day intervals)
SELECT create_hypertable('host_metrics', 'time', chunk_time_interval => INTERVAL '1 day');

-- Indexes for fast queries
CREATE INDEX idx_metrics_host_time ON host_metrics (host_id, time DESC);
CREATE INDEX idx_metrics_project_time ON host_metrics (project_id, time DESC);
CREATE INDEX idx_metrics_name_host_time ON host_metrics (metric_name, host_id, time DESC);
```

### Metric Names (canonical list)

| Metric Name          | Unit    | Description              |
|----------------------|---------|--------------------------|
| `cpu_percent`        | %       | Overall CPU usage        |
| `memory_percent`     | %       | RAM usage percentage     |
| `memory_used_bytes`  | bytes   | RAM used                 |
| `memory_total_bytes` | bytes   | RAM total                |
| `disk_percent`       | %       | Disk usage percentage    |
| `disk_used_bytes`    | bytes   | Disk used                |
| `disk_total_bytes`   | bytes   | Disk total               |
| `network_rx_bytes`   | bytes   | Network received (delta) |
| `network_tx_bytes`   | bytes   | Network sent (delta)     |

### How Metrics Are Written

```python
# Worker: process_metrics task
def process_metrics(host_id, project_id, timestamp, data):
    rows = []
    for metric_name, value in data.items():
        rows.append({
            "time": timestamp,
            "host_id": host_id,
            "project_id": project_id,
            "metric_name": metric_name,
            "value": value
        })
    # Bulk INSERT into host_metrics hypertable
    db.execute(insert(HostMetric), rows)
    db.commit()
```

### How Metrics Are Queried (Backend API)

```python
# Backend: query metrics for a host over a time range
def query_metrics(host_id: str, metric_name: str, start: datetime, end: datetime, step: str):
    # For raw data (short ranges)
    if step == "raw":
        return db.execute(
            select(HostMetric.time, HostMetric.value)
            .where(HostMetric.host_id == host_id)
            .where(HostMetric.metric_name == metric_name)
            .where(HostMetric.time.between(start, end))
            .order_by(HostMetric.time)
        ).all()

    # For aggregated data (long ranges), use time_bucket
    bucket = {"1h": "1 minute", "6h": "5 minutes", "24h": "15 minutes",
              "7d": "1 hour", "30d": "6 hours"}[step]
    return db.execute(text(f"""
        SELECT time_bucket('{bucket}', time) AS bucket,
               AVG(value) AS value
        FROM host_metrics
        WHERE host_id = :host_id
          AND metric_name = :metric_name
          AND time BETWEEN :start AND :end
        GROUP BY bucket ORDER BY bucket
    """), {"host_id": host_id, "metric_name": metric_name,
           "start": start, "end": end}).all()
```

### Data Retention Policies

```sql
-- Automatically drop raw metric chunks older than 7 days
SELECT add_retention_policy('host_metrics', INTERVAL '7 days');

-- Continuous aggregate for hourly rollups (kept 90 days)
CREATE MATERIALIZED VIEW host_metrics_hourly
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', time) AS bucket,
       host_id, project_id, metric_name,
       AVG(value) AS avg_value,
       MAX(value) AS max_value,
       MIN(value) AS min_value
FROM host_metrics
GROUP BY bucket, host_id, project_id, metric_name;

SELECT add_retention_policy('host_metrics_hourly', INTERVAL '90 days');

-- Continuous aggregate for daily rollups (kept 1 year)
CREATE MATERIALIZED VIEW host_metrics_daily
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', time) AS bucket,
       host_id, project_id, metric_name,
       AVG(value) AS avg_value,
       MAX(value) AS max_value,
       MIN(value) AS min_value
FROM host_metrics
GROUP BY bucket, host_id, project_id, metric_name;

SELECT add_retention_policy('host_metrics_daily', INTERVAL '365 days');
```

### Prometheus Role (Internal Only)

Prometheus is ONLY used for monitoring MonitorLite's own infrastructure:
- Scrape NGINX exporter (request rate, error rate, latency)
- Scrape Redis exporter (memory, connections, queue depth)
- Scrape PostgreSQL exporter (connections, query latency, replication lag)
- Scrape FastAPI `/metrics` endpoints (request count, latency per endpoint)
- Grafana dashboards for ops team (not customer-facing)

Prometheus does NOT receive any agent metrics. It has no Pushgateway.

---

## Service State Machine

Services follow a strict state model. Every status change is tracked.

### States

| State      | Meaning                                      |
|------------|----------------------------------------------|
| `UP`       | Service is running and healthy                |
| `DOWN`     | Service is not running or unreachable         |
| `DEGRADED` | Service is running but unhealthy (high latency, partial failure) |
| `UNKNOWN`  | No data received yet, or agent not reporting  |

### State Transitions

```
     ┌─────────────────────────────────┐
     │           UNKNOWN               │
     │  (initial state for new hosts)  │
     └───────┬────────────┬────────────┘
             │            │
        first UP      first DOWN
             ↓            ↓
     ┌───────────┐  ┌───────────┐
     │    UP     │←→│   DOWN    │  ← triggers alert on transition
     └─────┬─────┘  └─────┬─────┘
           │               │
      high latency    partial recovery
      or errors       or flapping
           ↓               ↓
     ┌───────────────────────┐
     │      DEGRADED         │
     └───────────────────────┘
```

### Transition Rules

| From       | To         | Trigger                              | Side Effect              |
|------------|------------|--------------------------------------|--------------------------|
| `UNKNOWN`  | `UP`       | First successful check               | Record service discovered |
| `UNKNOWN`  | `DOWN`     | First check fails                    | Create alert incident     |
| `UP`       | `DOWN`     | Check fails                          | Create alert incident, trigger AI analysis |
| `UP`       | `DEGRADED` | HTTP latency > 2000ms OR error rate > threshold | Create warning incident |
| `DOWN`     | `UP`       | Check succeeds                       | Resolve alert incident, send recovery notification |
| `DOWN`     | `DEGRADED` | Partially recovered                  | Update incident           |
| `DEGRADED` | `UP`       | Metrics return to normal             | Resolve warning           |
| `DEGRADED` | `DOWN`     | Full failure                         | Escalate to critical      |

### Service Event Recording

Every state transition creates a `service_events` row:

```python
def handle_service_state_change(service, new_status, details):
    old_status = service.status
    if old_status == new_status:
        return  # No change, no event

    # Record the transition
    event = ServiceEvent(
        service_id=service.id,
        old_status=old_status,
        new_status=new_status,
        timestamp=datetime.utcnow()
    )
    db.add(event)

    # Update service
    service.status = new_status
    service.last_checked = datetime.utcnow()

    # Side effects
    if new_status == "DOWN" and old_status in ("UP", "DEGRADED"):
        create_alert_incident(service, "service_down")
        trigger_ai_analysis(service.host_id, "service_crash")
    elif new_status == "UP" and old_status in ("DOWN", "DEGRADED"):
        resolve_alert_incidents(service, "service_down")
        send_recovery_notification(service)

    db.commit()
```

### DEGRADED Detection

For HTTP-type services:
- `DEGRADED` if response time > 2000ms but returns 2xx
- `DEGRADED` if intermittent failures (1 out of 3 checks fail)
- `DOWN` if 3 consecutive failures

For systemd/docker services:
- Only `UP` or `DOWN` (no degraded state — binary running/not running)

---

## Alert System

### Alert Lifecycle

Every alert incident follows this lifecycle:

```
TRIGGERED → ACKNOWLEDGED → RESOLVED
    │                          ↑
    └──────────────────────────┘
           (auto-resolve)
```

| Status          | Meaning                                                |
|-----------------|--------------------------------------------------------|
| `TRIGGERED`     | Condition met, notifications sent                       |
| `ACKNOWLEDGED`  | Human has seen it, working on fix                      |
| `RESOLVED`      | Condition no longer met (auto) or manually resolved    |

### Severity Levels

| Severity   | When Used                         | Notification Behavior          |
|------------|-----------------------------------|--------------------------------|
| `INFO`     | Informational, no action needed   | Log only, no notification      |
| `WARNING`  | Approaching threshold, attention needed | Notify once, then cooldown |
| `CRITICAL` | Immediate action required         | Notify immediately, repeat every 15 min until ACK |

### Deduplication Rules

**Problem**: Without deduplication, an alert rule that fires every 30s evaluation cycle will send hundreds of duplicate notifications.

**Rules**:
1. When an alert triggers, check `alert_incidents` for an existing `TRIGGERED` or `ACKNOWLEDGED` incident for the same `alert_rule_id + host_id` combo.
2. If one exists: do NOT create a new incident. Do NOT send another notification (unless CRITICAL repeat interval has passed).
3. Only create a new incident if no active (non-RESOLVED) incident exists for that rule+host.

```python
def maybe_create_incident(rule, host_id, current_value):
    existing = db.query(AlertIncident).filter(
        AlertIncident.alert_rule_id == rule.id,
        AlertIncident.host_id == host_id,
        AlertIncident.status.in_(["TRIGGERED", "ACKNOWLEDGED"])
    ).first()

    if existing:
        # Update the latest value but don't re-alert
        existing.last_value = current_value
        existing.last_checked_at = datetime.utcnow()

        # For CRITICAL: re-notify every 15 minutes
        if rule.severity == "CRITICAL" and existing.status == "TRIGGERED":
            if datetime.utcnow() - existing.last_notified_at > timedelta(minutes=15):
                send_notifications(existing)
                existing.last_notified_at = datetime.utcnow()
        return

    # No active incident — create new one
    incident = AlertIncident(
        alert_rule_id=rule.id,
        host_id=host_id,
        value=current_value,
        status="TRIGGERED",
        severity=rule.severity,
        fired_at=datetime.utcnow(),
        last_notified_at=datetime.utcnow()
    )
    db.add(incident)
    db.commit()
    send_notifications(incident)
```

### Cooldown Period

After an incident is RESOLVED, enforce a 5-minute cooldown before the same rule+host can trigger again:

```python
def is_in_cooldown(rule_id, host_id):
    last_resolved = db.query(AlertIncident).filter(
        AlertIncident.alert_rule_id == rule_id,
        AlertIncident.host_id == host_id,
        AlertIncident.status == "RESOLVED"
    ).order_by(AlertIncident.resolved_at.desc()).first()

    if last_resolved and last_resolved.resolved_at:
        return datetime.utcnow() - last_resolved.resolved_at < timedelta(minutes=5)
    return False
```

### Default Alert Rules

Seeded automatically when a project is created:

| Metric           | Operator | Threshold | Duration | Severity  |
|------------------|----------|-----------|----------|-----------|
| cpu_percent      | >        | 85        | 5 min    | WARNING   |
| cpu_percent      | >        | 95        | 5 min    | CRITICAL  |
| memory_percent   | >        | 90        | 5 min    | WARNING   |
| memory_percent   | >        | 98        | 2 min    | CRITICAL  |
| disk_percent     | >        | 80        | instant  | WARNING   |
| disk_percent     | >        | 95        | instant  | CRITICAL  |
| service_status   | =        | DOWN      | instant  | CRITICAL  |
| http_latency_ms  | >        | 2000      | 3 min    | WARNING   |
| http_status      | !=       | 2xx       | instant  | CRITICAL  |

Notification channels: Email (SMTP), Slack (webhook), Telegram (bot API), WhatsApp (Twilio/business API)

---

## Data Retention & Cost Control

### Retention Policies

| Data Type       | Raw Retention | Aggregated Retention | Storage           |
|-----------------|---------------|----------------------|-------------------|
| Metrics (raw)   | 7 days        | —                    | TimescaleDB       |
| Metrics (hourly)| —             | 90 days              | TimescaleDB (continuous aggregate) |
| Metrics (daily) | —             | 365 days             | TimescaleDB (continuous aggregate) |
| Logs            | Plan-based    | —                    | Loki              |
| Service events  | 90 days       | —                    | PostgreSQL        |
| Alert incidents | 365 days      | —                    | PostgreSQL        |
| AI analyses     | 365 days      | —                    | PostgreSQL        |

### Log Retention by Plan

| Plan     | Log Retention | Log Ingestion Limit     |
|----------|---------------|-------------------------|
| Starter  | 3 days        | 100 MB/host/day         |
| Pro      | 15 days       | 500 MB/host/day         |
| Business | 30 days       | 2 GB/host/day           |

### Enforcement

- Workers check plan limits BEFORE writing logs to Loki
- If limit exceeded: drop logs, increment a `logs_dropped` counter in PostgreSQL, notify user once per day
- Metrics are always accepted (small payload, predictable size)
- Old data is automatically purged by TimescaleDB retention policies and Loki retention

---

## Ingestion Protection

### Rate Limiting (per agent/API key)

| Layer   | Limit                           | Action on Exceed       |
|---------|----------------------------------|------------------------|
| NGINX   | 100 req/s per IP (burst 50)     | 429 Too Many Requests  |
| Ingestion API | 10 req/s per API key       | 429 + log violation    |
| Payload | Max 512 KB per request           | 413 Payload Too Large  |

### Payload Validation

The ingestion service MUST validate every incoming payload:

```python
# Validation rules (enforced in Pydantic schema)
MAX_PAYLOAD_SIZE = 512 * 1024  # 512 KB
MAX_SERVICES_PER_PAYLOAD = 100
MAX_LOG_LINES_PER_PAYLOAD = 200
MAX_LOG_MESSAGE_LENGTH = 4096  # bytes per log line

class IngestPayload(BaseModel):
    api_key: str = Field(min_length=32, max_length=128)
    timestamp: datetime
    metrics: Optional[MetricsData] = None
    services: Optional[List[ServiceData]] = Field(None, max_length=100)
    logs: Optional[List[LogEntry]] = Field(None, max_length=200)

    @validator('timestamp')
    def timestamp_not_future(cls, v):
        if v > datetime.utcnow() + timedelta(minutes=5):
            raise ValueError('Timestamp too far in the future')
        if v < datetime.utcnow() - timedelta(hours=1):
            raise ValueError('Timestamp too old')
        return v
```

### Authentication Enforcement

1. Every request MUST include a valid `api_key`
2. API key is looked up in `hosts` table (cached in Redis, 5-min TTL)
3. Invalid key → 401 immediately (before any processing)
4. Disabled/deleted hosts → 403
5. Log all authentication failures (source IP, attempted key prefix)

### Malformed Data Handling

- Invalid JSON → 400 with error message
- Valid JSON but schema violation → 400 with field-level errors
- Valid payload but unknown metric names → silently drop unknown fields, process known ones
- Negative metric values → reject (metrics must be >= 0)

---

## Queue System Design

### MVP: Redis Lists

```python
# Producer (Ingestion Service)
redis.lpush("queue:metrics", json.dumps(message))
redis.lpush("queue:services", json.dumps(message))
redis.lpush("queue:logs", json.dumps(message))

# Consumer (Celery Workers)
# Celery auto-consumes via BRPOP from configured queues
```

### Queue Interface (for future Kafka migration)

All queue interactions go through an abstraction layer:

```python
# workers/queue/interface.py
class QueueInterface(ABC):
    @abstractmethod
    def publish(self, queue_name: str, message: dict): ...

    @abstractmethod
    def consume(self, queue_name: str, handler: Callable): ...

# workers/queue/redis_queue.py
class RedisQueue(QueueInterface):
    def publish(self, queue_name: str, message: dict):
        self.redis.lpush(f"queue:{queue_name}", json.dumps(message))

# Future: workers/queue/kafka_queue.py
# class KafkaQueue(QueueInterface): ...
```

### Queue Names

| Queue              | Purpose                        | Consumer           |
|--------------------|--------------------------------|---------------------|
| `queue:metrics`    | Time-series metric data        | metrics_worker      |
| `queue:services`   | Service status updates         | services_worker     |
| `queue:logs`       | Log entries                    | logs_worker         |
| `queue:alerts`     | Alert evaluation triggers      | alerts_worker       |
| `queue:notifications` | Notification dispatch       | notifications_worker |

### Queue Monitoring

- Track queue depth (items pending) — expose via `/metrics` endpoint
- Alert if queue depth > 10,000 (workers falling behind)
- Alert if queue depth > 50,000 (critical — possible data loss with Redis memory limits)

---

## Multi-Tenant Model

Every query MUST be scoped by tenant:
- `user_id` → owns projects
- `project_id` → owns hosts
- `host_id` → owns metrics/services/logs

### Enforcement

```python
# Backend: every endpoint that accesses host data must verify ownership
async def verify_host_access(host_id: UUID, current_user: User, db: Session):
    host = db.query(Host).join(Project).filter(
        Host.id == host_id,
        Project.user_id == current_user.id
    ).first()
    if not host:
        raise HTTPException(404, "Host not found")  # 404, not 403 (don't leak existence)
    return host
```

---

## Authentication

- **Users**: JWT tokens (login/register via Backend API)
  - Algorithm: HS256
  - Expiry: 24 hours
  - Refresh tokens: 7-day rolling
  - Payload: `{user_id, email, exp}`
- **Agents**: API key per host (validated by Ingestion API)
  - Format: `ml_` + 40 hex characters (e.g., `ml_a1b2c3d4...`)
  - Generated server-side, shown once at host creation
  - Stored hashed in DB (bcrypt or SHA-256 with salt)

---

## Database Schema (PostgreSQL + TimescaleDB)

```sql
-- ============================================
-- PostgreSQL tables (core metadata)
-- ============================================

users (
    id UUID PK DEFAULT gen_random_uuid(),
    email VARCHAR UNIQUE NOT NULL,
    password_hash VARCHAR NOT NULL,
    name VARCHAR NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
)

projects (
    id UUID PK DEFAULT gen_random_uuid(),
    user_id UUID FK users ON DELETE CASCADE,
    name VARCHAR NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
)

hosts (
    id UUID PK DEFAULT gen_random_uuid(),
    project_id UUID FK projects ON DELETE CASCADE,
    hostname VARCHAR NOT NULL,
    ip VARCHAR,
    api_key_hash VARCHAR UNIQUE NOT NULL,  -- stored hashed
    api_key_prefix VARCHAR(8) NOT NULL,    -- first 8 chars for display (ml_a1b2...)
    status VARCHAR DEFAULT 'UNKNOWN',      -- UNKNOWN, UP, DOWN
    last_heartbeat TIMESTAMPTZ,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
)

services (
    id UUID PK DEFAULT gen_random_uuid(),
    host_id UUID FK hosts ON DELETE CASCADE,
    name VARCHAR NOT NULL,
    type VARCHAR NOT NULL,                 -- systemd, process, docker, http, port
    config JSONB DEFAULT '{}',
    status VARCHAR DEFAULT 'UNKNOWN',      -- UP, DOWN, DEGRADED, UNKNOWN
    last_checked TIMESTAMPTZ,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(host_id, name, type)
)

service_events (
    id UUID PK DEFAULT gen_random_uuid(),
    service_id UUID FK services ON DELETE CASCADE,
    old_status VARCHAR NOT NULL,
    new_status VARCHAR NOT NULL,
    timestamp TIMESTAMPTZ DEFAULT NOW()
    -- INDEX on (service_id, timestamp DESC)
)

alert_rules (
    id UUID PK DEFAULT gen_random_uuid(),
    project_id UUID FK projects ON DELETE CASCADE,
    host_id UUID FK hosts ON DELETE SET NULL,  -- NULL = applies to all hosts in project
    metric VARCHAR NOT NULL,
    operator VARCHAR NOT NULL,                 -- gt, lt, eq, neq
    threshold FLOAT NOT NULL,
    duration_seconds INT DEFAULT 0,            -- 0 = instant, 300 = 5 min sustained
    severity VARCHAR DEFAULT 'WARNING',        -- INFO, WARNING, CRITICAL
    enabled BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
)

alert_incidents (
    id UUID PK DEFAULT gen_random_uuid(),
    alert_rule_id UUID FK alert_rules ON DELETE CASCADE,
    host_id UUID FK hosts ON DELETE CASCADE,
    value FLOAT NOT NULL,
    status VARCHAR DEFAULT 'TRIGGERED',        -- TRIGGERED, ACKNOWLEDGED, RESOLVED
    severity VARCHAR NOT NULL,                 -- copied from rule at trigger time
    fired_at TIMESTAMPTZ DEFAULT NOW(),
    acknowledged_at TIMESTAMPTZ,
    resolved_at TIMESTAMPTZ,
    last_value FLOAT,                          -- most recent metric value
    last_checked_at TIMESTAMPTZ,               -- last evaluation time
    last_notified_at TIMESTAMPTZ               -- for CRITICAL re-notification
)

notification_channels (
    id UUID PK DEFAULT gen_random_uuid(),
    user_id UUID FK users ON DELETE CASCADE,
    type VARCHAR NOT NULL,                     -- email, slack, telegram, whatsapp
    config JSONB NOT NULL,
    enabled BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
)

notifications_log (
    id UUID PK DEFAULT gen_random_uuid(),
    incident_id UUID FK alert_incidents ON DELETE CASCADE,
    channel_id UUID FK notification_channels ON DELETE CASCADE,
    status VARCHAR DEFAULT 'pending',          -- pending, sent, failed
    error_message TEXT,
    sent_at TIMESTAMPTZ
)

billing_plans (
    id UUID PK DEFAULT gen_random_uuid(),
    name VARCHAR NOT NULL,
    price_inr INT NOT NULL,
    max_hosts INT,                             -- NULL = unlimited
    log_retention_days INT DEFAULT 3,
    log_ingestion_mb_per_host_day INT DEFAULT 100,
    features JSONB DEFAULT '{}'
)

subscriptions (
    id UUID PK DEFAULT gen_random_uuid(),
    user_id UUID FK users ON DELETE CASCADE,
    plan_id UUID FK billing_plans,
    status VARCHAR DEFAULT 'active',           -- active, cancelled, expired, past_due
    razorpay_subscription_id VARCHAR,
    starts_at TIMESTAMPTZ,
    ends_at TIMESTAMPTZ
)

ai_analyses (
    id UUID PK DEFAULT gen_random_uuid(),
    host_id UUID FK hosts ON DELETE CASCADE,
    trigger_type VARCHAR NOT NULL,             -- service_crash, error_spike, high_cpu
    input_summary TEXT,
    root_cause TEXT,
    fix_suggestion TEXT,
    prevention TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW()
)

-- ============================================
-- TimescaleDB hypertable (time-series metrics)
-- ============================================

host_metrics (
    time TIMESTAMPTZ NOT NULL,
    host_id UUID NOT NULL,
    project_id UUID NOT NULL,
    metric_name VARCHAR(64) NOT NULL,
    value DOUBLE PRECISION NOT NULL
)
-- Hypertable with 1-day chunks
-- Retention: 7 days raw, 90 days hourly aggregate, 365 days daily aggregate
-- See "Metrics Storage Architecture" section for full setup SQL
```

---

## Data Flow

```
1. Agent collects data every 10 seconds
2. Agent POST → NGINX (rate limit check) → Ingestion API
3. Ingestion validates:
   a. Payload size ≤ 512 KB
   b. JSON schema valid
   c. API key valid (Redis cache → PostgreSQL fallback)
   d. Timestamp reasonable (not future, not > 1 hour old)
4. Ingestion pushes to Redis queues (fire-and-forget):
   - queue:metrics  ← {host_id, project_id, timestamp, metrics}
   - queue:services ← {host_id, project_id, timestamp, services}
   - queue:logs     ← {host_id, project_id, timestamp, logs}
5. Ingestion updates host.last_heartbeat (async, non-blocking)
6. Ingestion returns 200 immediately

7. Celery workers consume from Redis:
   a. metrics_worker: INSERT into TimescaleDB host_metrics hypertable
   b. services_worker: Upsert services in PostgreSQL, run state machine, create events
   c. logs_worker: Check plan limits → push to Loki HTTP API
   d. alert_worker (Celery beat, every 30s): Query TimescaleDB for rule evaluation → create incidents → dispatch notifications

8. Backend API serves the frontend:
   - Metrics: query TimescaleDB (raw for short ranges, aggregates for long ranges)
   - Logs: query Loki via LogQL
   - Services/alerts/users: query PostgreSQL

9. AI engine (Celery task, triggered by events):
   - Gathers context: recent metrics from TimescaleDB, recent logs from Loki, service events from PG
   - Calls Claude API
   - Stores analysis in ai_analyses table
```

---

## Agent Data Format

The Go agent sends JSON payloads to the ingestion API:

```json
{
  "api_key": "ml_a1b2c3d4e5f6g7h8i9j0k1l2m3n4o5p6q7r8s9t0",
  "timestamp": "2026-04-13T12:00:00Z",
  "metrics": {
    "cpu_percent": 45.2,
    "memory_percent": 72.1,
    "memory_used_bytes": 8053063680,
    "memory_total_bytes": 17179869184,
    "disk_percent": 55.0,
    "disk_used_bytes": 107374182400,
    "disk_total_bytes": 214748364800,
    "network_rx_bytes": 1048576,
    "network_tx_bytes": 524288
  },
  "services": [
    {
      "name": "nginx",
      "type": "systemd",
      "status": "UP",
      "details": {}
    },
    {
      "name": "my-app",
      "type": "docker",
      "status": "UP",
      "details": {"container_id": "abc123", "image": "myapp:latest"}
    },
    {
      "name": "https://api.example.com/health",
      "type": "http",
      "status": "DEGRADED",
      "details": {"status_code": 200, "latency_ms": 2500}
    }
  ],
  "logs": [
    {
      "source": "nginx",
      "level": "error",
      "message": "upstream timed out",
      "timestamp": "2026-04-13T11:59:58Z"
    }
  ]
}
```

**Service status values from agent**: `UP`, `DOWN`, `DEGRADED` (for HTTP with high latency)

---

## AI Analysis

Triggers automatically when:
- Service crashes (status changes to DOWN) — immediate
- Error spike in logs (>10 errors in 1 minute from same host) — checked every 60s
- CPU sustained > 90% for 10 minutes — checked every 60s

Rate limit: max 1 analysis per host per 5 minutes (avoid API cost explosion).

Plan restriction: Pro and Business only. Starter shows "Upgrade" prompt.

Output format:
```json
{
  "root_cause": "...",
  "fix": "...",
  "prevention": "..."
}
```

---

## Billing Plans

| Plan     | Price (INR/mo) | Hosts     | Log Retention | Log Limit          | Features                              |
|----------|----------------|-----------|---------------|--------------------|---------------------------------------|
| Starter  | ₹199/host      | Up to 5   | 3 days        | 100 MB/host/day    | Metrics, services, alerts, email      |
| Pro      | ₹499/host      | Up to 20  | 15 days       | 500 MB/host/day    | + Logs viewer, AI insights, Slack/Telegram |
| Business | ₹999/host      | Unlimited | 30 days       | 2 GB/host/day      | + Reports, WhatsApp, priority support |

Payment gateway: Razorpay

---

## Scalability Rules

### Horizontal Scaling

| Service          | Scaling Strategy                                     |
|------------------|------------------------------------------------------|
| Ingestion API    | Multiple uvicorn workers behind NGINX. Stateless — scale by adding replicas. |
| Celery Workers   | Add more worker processes/containers. Each queue can have dedicated workers. |
| Backend API      | Multiple uvicorn workers behind NGINX. Stateless — scale by adding replicas. |
| Redis            | Single instance for MVP. Redis Cluster or managed Redis for production. |
| PostgreSQL       | Read replicas for backend queries. Primary for writes. |
| TimescaleDB      | Same PostgreSQL instance for MVP. Dedicated instance at scale. |
| Loki             | Single instance for MVP. Scale with S3 backend at production scale. |

### Design Principles for Scale

1. **All services are stateless**: No in-memory state, no local file dependencies. Any instance can handle any request.
2. **Separate read and write paths**: Ingestion (write) and Backend (read) are separate services. They can scale independently.
3. **Queue absorbs spikes**: Redis queue buffers bursts. Workers process at their own pace. Ingestion never waits for storage.
4. **No direct writes from API to storage**: Backend API only reads. All writes go through the queue → worker pipeline.
5. **Database connection pooling**: Use PgBouncer or SQLAlchemy pool settings to manage connections at scale.
6. **Idempotent workers**: Workers can safely retry failed tasks without creating duplicate data (use upserts, check-before-insert).

### Queue Migration Path (Redis → Kafka)

When to migrate:
- Queue depth consistently > 50,000
- Need message replay/reprocessing
- Need multiple consumer groups

How to migrate:
1. Implement `KafkaQueue` class extending `QueueInterface`
2. Change `QUEUE_BACKEND=kafka` in environment
3. Topics map 1:1 to queue names
4. No application code changes needed (workers consume through the same interface)

---

## Project Structure

```
monitoring/
├── CLAUDE.md                    # This file — single source of truth
├── specs/                       # Detailed specs per component
│   ├── phase1/                  # MVP
│   ├── phase2/                  # Multi-user + logs + alerts
│   ├── phase3/                  # AI + reports + billing
│   └── phase4/                  # K8s + scaling
├── docker-compose.yml           # All infrastructure services
├── agent/                       # Go monitoring agent
│   ├── cmd/agent/main.go
│   ├── internal/
│   └── go.mod
├── ingestion/                   # FastAPI ingestion service (port 8001)
│   ├── app/
│   │   ├── main.py
│   │   ├── api/
│   │   ├── schemas/
│   │   ├── services/
│   │   └── config.py
│   ├── requirements.txt
│   └── Dockerfile
├── backend/                     # FastAPI backend API (port 8000)
│   ├── app/
│   │   ├── main.py
│   │   ├── api/
│   │   ├── models/
│   │   ├── schemas/
│   │   ├── services/
│   │   └── config.py
│   ├── requirements.txt
│   └── Dockerfile
├── workers/                     # Celery workers
│   ├── tasks/
│   ├── queue/                   # Queue abstraction (Redis now, Kafka later)
│   ├── celeryconfig.py
│   └── Dockerfile
├── frontend/                    # React dashboard
│   ├── src/
│   ├── package.json
│   └── Dockerfile
├── nginx/                       # NGINX config
│   └── nginx.conf
├── migrations/                  # Alembic migrations (PostgreSQL + TimescaleDB)
└── deploy/                      # Terraform + CI/CD
```

---

## Session Rules for Claude

1. **Read `CLAUDE.md` first** — always. This is the source of truth.
2. **Read the relevant spec file** — each session has a spec in `specs/phaseN/`.
3. **Build only what the spec says** — no extras, no "nice to haves."
4. **Follow the project structure** — put files where the structure says.
5. **Use the exact tech stack** — don't substitute libraries. TimescaleDB for metrics, not Prometheus writes.
6. **Include Dockerfiles** — every service must be containerized.
7. **Include docker-compose entries** — update docker-compose.yml for new services.
8. **Write tests** — at least basic tests for each component.
9. **Handle errors properly** — but don't over-engineer error handling.
10. **Use environment variables** — for all config (DB URLs, API keys, ports).
11. **Follow the service state machine** — UP/DOWN/DEGRADED/UNKNOWN, with proper transitions.
12. **Follow the alert lifecycle** — TRIGGERED/ACKNOWLEDGED/RESOLVED with deduplication.
13. **Enforce tenant isolation** — every query scoped by project_id or user_id.
14. **Use the queue abstraction** — all storage writes go through Redis queue → workers.

---

## Development Phases & Sessions

### Phase 1 — MVP (Sessions 1-7)
| Session | Component | Spec File |
|---------|-----------|-----------|
| 1 | Docker Compose + Infrastructure | `specs/phase1/01-infrastructure.md` |
| 2 | PostgreSQL Schema + Migrations | `specs/phase1/02-database.md` |
| 3 | Ingestion Service | `specs/phase1/03-ingestion.md` |
| 4 | Celery Workers (metrics + services) | `specs/phase1/04-workers.md` |
| 5 | Go Agent (metrics + services) | `specs/phase1/05-agent.md` |
| 6 | Backend API (auth + hosts + metrics) | `specs/phase1/06-backend-api.md` |
| 7 | Frontend Dashboard (basic) | `specs/phase1/07-frontend.md` |

### Phase 2 — Logs + Alerts + Multi-user (Sessions 8-13)
| Session | Component | Spec File |
|---------|-----------|-----------|
| 8 | Log pipeline (agent → Loki) | `specs/phase2/08-logs-pipeline.md` |
| 9 | Alert engine + email notifications | `specs/phase2/09-alerts.md` |
| 10 | Slack + Telegram notifications | `specs/phase2/10-notifications.md` |
| 11 | Log viewer UI | `specs/phase2/11-log-viewer-ui.md` |
| 12 | Alerts UI | `specs/phase2/12-alerts-ui.md` |
| 13 | Multi-user + project management | `specs/phase2/13-multi-user.md` |

### Phase 3 — AI + Reports + Billing (Sessions 14-18)
| Session | Component | Spec File |
|---------|-----------|-----------|
| 14 | AI analysis engine | `specs/phase3/14-ai-engine.md` |
| 15 | AI insights UI | `specs/phase3/15-ai-ui.md` |
| 16 | Reports (daily/monthly) | `specs/phase3/16-reports.md` |
| 17 | Billing + Razorpay integration | `specs/phase3/17-billing.md` |
| 18 | Settings + profile UI | `specs/phase3/18-settings-ui.md` |

### Phase 4 — Scale + Polish (Sessions 19-22)
| Session | Component | Spec File |
|---------|-----------|-----------|
| 19 | WhatsApp notifications | `specs/phase4/19-whatsapp.md` |
| 20 | Agent install script + docs | `specs/phase4/20-agent-installer.md` |
| 21 | Landing page | `specs/phase4/21-landing-page.md` |
| 22 | Kubernetes monitoring | `specs/phase4/22-kubernetes.md` |