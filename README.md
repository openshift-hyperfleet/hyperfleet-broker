# Hyperfleet Broker Library

A Go library that provides a simplified abstraction layer for pub/sub messaging with built-in CloudEvents support. The library supports multiple message brokers (RabbitMQ, Google Pub/Sub, and PostgreSQL) through a unified API, making it easy to switch between brokers or develop broker-agnostic applications.

The RabbitMQ and Google Pub/Sub backends use [Watermill](https://github.com/ThreeDotsLabs/watermill); the PostgreSQL event log backend implements the seam natively. Both are abstracted from users.


## Features

- **Multiple Broker Support**: Works with RabbitMQ, Google Pub/Sub, and PostgreSQL out of the box
- **CloudEvents Integration**: Built-in support for CloudEvents format with automatic conversion
- **Logger Integration**: Uses Go's standard `log/slog` - pass any `*slog.Logger`
- **Flexible Configuration**: YAML configuration files with environment variable overrides via Viper
- **Worker Pools**: Configurable parallel message processing for subscribers
- **Subscription Management**: Flexible subscription IDs for load balancing (shared subscriptions) or fanout (separate subscriptions)
- **Health Checks**: Built-in `Health()` method on `Publisher` for readiness probes (per [HyperFleet Health Endpoints standard](https://github.com/openshift-hyperfleet/architecture/blob/main/hyperfleet/standards/health-endpoints.md))
- **Prometheus Metrics**: Built-in instrumentation with `MetricsRecorder` (per [HyperFleet Metrics Standard](https://github.com/openshift-hyperfleet/architecture/blob/main/hyperfleet/standards/metrics.md))
- **Simple API**: Clean, easy-to-use interface that hides Watermill complexity

## Installation

```bash
go get github.com/openshift-hyperfleet/hyperfleet-broker
```

## Logger Integration

The broker library uses Go's standard `log/slog` package. Pass any `*slog.Logger` when creating publishers and subscribers.

### Usage Examples

```go
// Create metrics recorder (required)
metrics := broker.NewMetricsRecorder("my-component", "v1.0.0", prometheus.DefaultRegisterer)

// Use the default slog logger
publisher, err := broker.NewPublisher(slog.Default(), metrics)

// Use a JSON handler
appLogger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
publisher, err := broker.NewPublisher(appLogger, metrics)

// Use any *slog.Logger (e.g. with hyperfleet-logger handler)
appLogger := slog.New(hfl.NewHandler("my-component", "v1.0.0"))
publisher, err := broker.NewPublisher(appLogger, metrics)
```

## Quick Start

<details>
<summary><strong>Publisher Example</strong></summary>

```go
package main

import (
    "context"
    "log"
    "log/slog"
    "time"

    cloudevents "github.com/cloudevents/sdk-go/v2"
    "github.com/cloudevents/sdk-go/v2/event"
    "github.com/openshift-hyperfleet/hyperfleet-broker/broker"
    "github.com/prometheus/client_golang/prometheus"
)

func main() {
    // Create logger, metrics, and publisher
    appLogger := slog.Default()
    metrics := broker.NewMetricsRecorder("example-publisher", "v1.0.0", prometheus.DefaultRegisterer)
    publisher, err := broker.NewPublisher(appLogger, metrics)
    if err != nil {
        log.Fatalf("Failed to create publisher: %v", err)
    }
    defer publisher.Close()

    ctx := context.Background()
    topic := "example-topic"

    // Create a CloudEvent
    evt := event.New()
    evt.SetType("com.example.event.created")
    evt.SetSource("example-publisher")
    evt.SetID("event-123")
    evt.SetTime(time.Now())
    evt.SetData(cloudevents.ApplicationJSON, map[string]interface{}{
        "message": "Hello from publisher",
        "timestamp": time.Now().Format(time.RFC3339),
    })

    // Publish to topic with context
    if err := publisher.Publish(ctx, topic, &evt); err != nil {
        log.Printf("Error publishing event: %v", err)
    } else {
        log.Printf("Published event: %s", evt.ID())
    }
}
```

</details>

Note for Google Pub/Sub: The Google Pub/Sub publisher implementation (via Watermill/Google Cloud SDK) starts background goroutines (for batching, connection management, etc.).
The app should call `Close()` to avoid leaking these background goroutines and resources.

### Health Check

The `Publisher` interface exposes a `Health(ctx context.Context) error` method that consumers can use to verify broker connectivity, typically in `/readyz` endpoints:

```go
if err := publisher.Health(ctx); err != nil {
    // Broker is unhealthy — return 503
    log.Printf("Broker health check failed: %v", err)
}
```

The health check implementation varies by broker:
- **RabbitMQ**: Checks if the AMQP connection is open and not closed (in-memory, no network call)
- **PostgreSQL**: Pings the pgx connection pool (bounded at 5s when the caller's context has no deadline)
- **Google Pub/Sub**: Performs a lightweight `GetTopic` API call (3s timeout) on a non-existent probe topic to verify connectivity. A `NotFound` response confirms the round-trip succeeded. Requires the `pubsub.topics.get` permission, which is **not** included in `roles/pubsub.publisher`. You must grant an additional role such as `roles/pubsub.viewer`, `roles/pubsub.editor`, or a custom role containing `pubsub.topics.get`.

<details>
<summary><strong>Subscriber Example</strong></summary>

```go
package main

import (
    "context"
    "log"
    "log/slog"
    "os"
    "os/signal"
    "syscall"

    "github.com/cloudevents/sdk-go/v2/event"
    "github.com/openshift-hyperfleet/hyperfleet-broker/broker"
    "github.com/prometheus/client_golang/prometheus"
)

func main() {
    // Create logger, metrics, and subscriber with subscription ID
    // Subscribers with the same subscription ID share messages (load balancing)
    // Subscribers with different IDs receive all messages (fanout)
    appLogger := slog.Default()
    metrics := broker.NewMetricsRecorder("example-subscriber", "v1.0.0", prometheus.DefaultRegisterer)
    subscriptionID := "shared-subscription"
    subscriber, err := broker.NewSubscriber(appLogger, subscriptionID, metrics)
    if err != nil {
        log.Fatalf("Failed to create subscriber: %v", err)
    }
    defer subscriber.Close()

    ctx, cancel := context.WithCancel(context.Background())
    defer cancel()

    topic := "example-topic"

    // Define handler function
    handler := func(ctx context.Context, evt *event.Event) error {
        log.Printf("Received event - ID: %s, Type: %s, Source: %s",
            evt.ID(), evt.Type(), evt.Source())

        // Extract data
        var data map[string]interface{}
        if err := evt.DataAs(&data); err == nil {
            log.Printf("Event data: %+v", data)
        }

        return nil
    }

    // Subscribe to topic
    if err := subscriber.Subscribe(ctx, topic, handler); err != nil {
        log.Fatalf("Failed to subscribe: %v", err)
    }

    // Wait for interrupt signal
    sigChan := make(chan os.Signal, 1)
    signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
    <-sigChan

    log.Printf("Shutting down subscriber...")
}
```

</details>

## Configuration

The library uses a `broker.yaml` configuration file that can be placed in:
1. The same directory as your executable
2. The current working directory
3. A path specified by the `BROKER_CONFIG_FILE` environment variable

<details>
<summary><strong>Configuration File Example (`broker.yaml`)</strong></summary>

```yaml
broker:
  # Broker type: "rabbitmq", "googlepubsub", or "postgres"
  type: rabbitmq

  # RabbitMQ Configuration
  rabbitmq:
    url: amqp://guest:guest@localhost:5672/
    exchange_type: topic
    prefetch_count: 10
    publisher_confirm: false

  # PostgreSQL Configuration (event log backend)
  postgres:
    host: postgres.database.svc
    port: 5432
    database: event_store
    user: event_store_app
    password: ""
    sslmode: verify-full
    ca_cert_file: /etc/pki/ca.crt
    pool_max_conns: 10
    poll_interval: 1s
    fetch_cooldown: 100ms
    batch_size: 10
    grace_period: 5s
    lease_duration: 30s
    max_attempts: 5
    retry_backoff: 200ms
    retention: 24h

  # Google Pub/Sub Configuration
  googlepubsub:
    project_id: my-gcp-project
    
    # Subscription settings
    ack_deadline_seconds: 60          # 10-600 seconds (default: 10)
    message_retention_duration: "604800s"  # 10m to 31d (default: 7 days)
    expiration_ttl: "2678400s"        # Min 1d, or 0 = never expire (default: 31 days)
    enable_message_ordering: false    # Enable ordered delivery by ordering key
    retry_min_backoff: "10s"          # 0s to 600s
    retry_max_backoff: "600s"         # 0s to 600s
    
    # Dead letter settings
    dead_letter_topic: "my-dead-letter-topic"  # Auto-created if create_topic_if_missing is true
    dead_letter_max_attempts: 5       # 5-100 (default: 5)
    
    # Receive settings (client-side flow control)
    max_outstanding_messages: 1000
    max_outstanding_bytes: 104857600  # 100MB
    num_goroutines: 10
    
    # Behavior flags (default: false - infrastructure must exist)
    create_topic_if_missing: true        # Auto-create topic if it doesn't exist
    create_subscription_if_missing: true # Auto-create subscription if it doesn't exist

# Subscriber Configuration
subscriber:
  parallelism: 10  # Number of parallel subcription 

# Debugging: Enable configuration logging
log_config: false  # Set to true to log full configuration on startup
```

</details>

### Configuration Options

### Auto creation of infrastructure (topics & subscriptions)

#### Google PubSub behavior

By default, this library will **not** create any Google Pub/Sub infrastructure for you. That means topics and subscriptions are expected to exist already. You can opt into automatic creation of missing topics or subscriptions using the following flags in your configuration:

- `broker.googlepubsub.create_topic_if_missing`:  
  - If set to `true`, missing Pub/Sub topics referenced in your configuration will be created automatically at startup.
  - If set to `false` (default), attempting to use a topic that does not exist will cause an error.

- `broker.googlepubsub.create_subscription_if_missing`:  
  - If set to `true`, subscriptions will be created automatically if they do not yet exist.
  - If set to `false` (default), subscribers will fail if the subscription does not exist.

#### Example

```yaml
broker:
  googlepubsub:
    create_topic_if_missing: true
    create_subscription_if_missing: true
```

The `create_*_if_missing` settings only apply **if you have sufficient permissions** (e.g., `pubsub.topics.create` and/or `pubsub.subscriptions.create` on the GCP project).

If you use **dead letter topics** (`dead_letter_topic`), the library will also auto-create the dead letter topic—as long as `create_topic_if_missing` is enabled.

**Best practice:**  
- Use the auto-create flags in development environments.
- For production, it's recommended to provision resources ahead of time (via Terraform, gcloud CLI, etc.) and keep these flags disabled for least-privilege principle.

#### RabbitMQ behavior

RabbitMQ works differently—there are no `create_*_if_missing` flags for RabbitMQ.

With RabbitMQ (AMQP protocol), exchanges and queues are **always declared automatically** when you publish or subscribe. This is the standard AMQP pattern:

- The library uses watermill's `NewDurablePubSubConfig` which declares durable exchanges and queues on first use
- Declaration is **idempotent**—if the exchange/queue already exists with compatible settings, it's a no-op
- There's no way to "fail if not exists" like with Google Pub/Sub

| Aspect | RabbitMQ (AMQP) | Google Pub/Sub |
|--------|-----------------|----------------|
| Resource creation | Declared inline as part of protocol | Separate API calls |
| Default behavior | Always creates if missing | Must opt-in with `create_*_if_missing` |
| Typical pattern | Declare on connect | Pre-provision infrastructure |

**Summary:**
- **RabbitMQ**: Infrastructure (exchanges, queues) is always auto-created—no configuration needed
- *

#### PostgreSQL configuration (event log backend)

The `postgres` broker type stores events in an append-only `broker_events` table with a per-topic sequence and a cursor per (topic, subscription): fan-out is independent cursor advancement, and competing consumers reserve disjoint sequence ranges.

A PostgreSQL subscriber accepts one handler per topic per instance; a second `Subscribe` for the same topic returns an error. RabbitMQ and Google Pub/Sub subscribers register additional competing handlers.

Connection settings are discrete fields assembled into the DSN by the library:

- **`broker.postgres.host`** (required): PostgreSQL host
- **`broker.postgres.port`** (default: `5432`)
- **`broker.postgres.database`** (required): database name (typically `event_store`)
- **`broker.postgres.user`** (required) / **`broker.postgres.password`**: credentials (an empty password is allowed)
- **`broker.postgres.sslmode`** (required, no default): one of `disable`, `require`, `verify-ca`, `verify-full`
- **`broker.postgres.ca_cert_file`**: path to the CA bundle, sent as `sslrootcert` when set

Behavior settings:

- **`broker.postgres.pool_max_conns`** (default: `10`): pgx connection pool size
- **`broker.postgres.poll_interval`** (default: `1s`): idle poll cadence
- **`broker.postgres.fetch_cooldown`** (default: `100ms`): pause after finishing a range, so replicas sharing a subscription interleave
- **`broker.postgres.batch_size`** (default: `10`): events reserved per range claim
- **`broker.postgres.grace_period`** (default: `5s`): how long a sequence hole waits before being skipped as a rolled-back insert; must exceed the longest publish transaction, or the guard can skip an in-flight event
- **`broker.postgres.lease_duration`** (default: `30s`): range-claim lifetime for crash recovery
- **`broker.postgres.max_attempts`** (default: `5`): delivery attempts per (topic, subscription, sequence) before the event is skipped for that subscription
- **`broker.postgres.retry_backoff`** (default: `200ms`): released-range reclaim delay
- **`broker.postgres.retention`** (default: `24h`): each subscriber passes its configured window to the maintenance routine, which drops expired daily partitions. Partitions are shared across the database, so the shortest window of any caller governs drops for every topic and subscription. Keep the value uniform per database. A subscription that falls behind dropped partitions loses those events

**Schema prerequisite.** Apply the `event_store` migrations before startup. They install the `broker_maintenance` routine, which the retention reaper calls to create and rotate partitions.

**Migrations:** the `event_store` schema ships as versioned SQL migrations embedded in `broker/eventstore`. A migration executor applies them with `broker.MigrateEventStore(ctx, logger)`. In HyperFleet, the planned executor is the Sentinel chart's init container; adapter deployments run no migrations.

- `MigrateEventStore` reads configuration the same way as `NewPublisher` and `NewSubscriber`: `broker.yaml`, environment, or a config map. With the runtime's `broker.yaml`, it uses the same host, database, `sslmode`, and CA file.
- It requires `broker.type: postgres`. Connect as `event_store_migrate`: set `BROKER_POSTGRES_USER` and `BROKER_POSTGRES_PASSWORD` from the migration Secret.
- It applies pending migrations in one `READ COMMITTED` transaction under a PostgreSQL advisory lock. Concurrent runs serialize, and a rerun changes nothing.
- It records applied versions in `event_store.broker_schema_migrations`.

`example/cmd/migrate` and `example/postgres/` show the full sequence.

Before the first run the platform admin provisions the database:

```sql
CREATE ROLE event_store_migrate LOGIN PASSWORD '...';
CREATE ROLE event_store_app LOGIN PASSWORD '...';
REVOKE CONNECT, TEMPORARY ON DATABASE event_store FROM PUBLIC;
GRANT CONNECT ON DATABASE event_store TO event_store_migrate, event_store_app;
GRANT TEMPORARY ON DATABASE event_store TO event_store_migrate;
ALTER ROLE event_store_app IN DATABASE event_store SET search_path = event_store;
-- then either:
GRANT CREATE ON DATABASE event_store TO event_store_migrate;
-- or, connected to event_store:
CREATE SCHEMA event_store AUTHORIZATION event_store_migrate;
```

Do not grant `CONNECT` to any other role, including any role that `hyperfleet-operator` holds. The migrations grant `event_store_app` schema `USAGE` and `SELECT, INSERT, UPDATE` on the event-log tables, and `DELETE` on `broker_event_attempts` only. `event_store_app` gets no DDL and no `DELETE` on the other tables. No other role gets schema or table access.

**Maintenance lifecycle.** Each subscriber replica starts a retention reaper on its first subscription. The reaper runs immediately and then every minute. The routine creates today's and tomorrow's UTC partitions. A publisher-only process performs no rotation. A deployment that publishes must keep at least one subscriber running, or call the routine from an external scheduler at least daily for as long as publishing continues. If a maintenance pass fails during a concurrent partition creation, the reaper tries again on its next interval.

**Missed rotation.** The event log has no `DEFAULT` partition, so nothing absorbs a missed rotation, and the planned defense is an alert. A `DEFAULT` partition is not used because rows accepted there would block creation of the corresponding daily partition. Publishing fails when rotation falls behind and the current UTC day has no partition. The reaper logs routine failures as `failed to run event log maintenance`. The partition pre-creation lag metric comes with HYPERFLEET-1881 and its alert with HYPERFLEET-1882. Until both land, monitor the maintenance errors in subscriber logs.

**Consumer lag** is observable in one SQL query — the topic's allocated head minus each subscription's acknowledged position:

```sql
SELECT c.topic, c.subscription_id, s.next - 1 - c.acked AS lag
FROM broker_cursors c
JOIN broker_topic_seq s ON s.topic = c.topic
ORDER BY lag DESC;
```

### Message processing parallelism

Message processing parallelism is controlled by a combination of a **broker-agnostic worker pool** and **broker-specific pull settings**.

The key concept for parallel processing is allowing a certain number of "in flight" messages from the broker. This means that the broker will not wait for a message to be acknoledge to deliver the next one, up to the specified number of allowed unacknowledge messages. This setting is specific per broker, and the library does not try to hide this settings from the user to make looking for help easier in case of errors.

After setting the maximum number of allowed "in flight" messages, further settings are used to specify the number of parallel processes handling these messages.

- **Global worker pool (`subscriber.parallelism`)**
  - This setting is needed for implementations that do not implement their own worker pool (currently RabbitMQ); the PostgreSQL backend spawns this many range workers per topic
  - Controls how many **independent workers** are created per subscriber.
  - Each worker runs the handler in its own goroutine, allowing multiple messages to be processed at the same time.
  - Default value is **1** if not set.
  - Can be configured in YAML or via environment variable:
    - YAML:
      ```yaml
      subscriber:
        parallelism: 1
      ```
    - Env:
      ```bash
      export SUBSCRIBER_PARALLELISM=1
      ```

- **RabbitMQ-specific options**
  - **`broker.rabbitmq.prefetch_count`**:
    - Maximum number of unacknowledged messages that RabbitMQ will deliver **per consumer**.
    - Higher values increase throughput but also increase the number of in-flight messages and memory usage.
    - `0` means “no limit” (RabbitMQ can send as many messages as possible to each worker).
  - **`broker.rabbitmq.prefetch_size`**:
    - Byte-based limit for unacknowledged messages per consumer.
    - `0` means “no limit”; in most cases you will only tune `prefetch_count` and leave this at `0`.
  - Combined with `subscriber.parallelism`, the effective concurrency is roughly:
    - max in-flight messages ≈ `subscriber.parallelism` × `prefetch_count`
    - Example: `parallelism=5` and `prefetch_count=20` → up to ~100 messages in flight for that subscriber.

- **Google Pub/Sub-specific options**
  - ⚠️ Please note that watermill's PubSub subscriber implementation already provides a way to process messages in parallel. So there is no need to increase `subscriber.parallelism` above 1
  
  **Receive Settings (client-side flow control):**
  - **`broker.googlepubsub.max_outstanding_messages`**:
    - Upper bound on the total number of messages being processed at once by the subscriber.
    - Acts as a backpressure mechanism; when the limit is reached, the client stops pulling new messages until some are acked.
  - **`broker.googlepubsub.max_outstanding_bytes`**:
    - Upper bound on the total size of messages being processed at once.
    - Alternative to message count for limiting by payload size.
  - **`broker.googlepubsub.num_goroutines`**:
    - Number of internal goroutines used by the Pub/Sub client to pull and dispatch messages.
    - Higher values can increase throughput on busy topics but also increase load on the broker and your application.
  - Together with `subscriber.parallelism`, these settings determine how many messages can be **pulled and processed concurrently** for each subscription.
  
  **Subscription Settings:**
  - **`broker.googlepubsub.ack_deadline_seconds`** (10-600, default: 10):
    - Time in seconds that Pub/Sub waits for the subscriber to acknowledge receipt before resending.
    - Increase this for long-running message handlers.
  - **`broker.googlepubsub.message_retention_duration`** (10m-31d, default: 7 days):
    - How long to retain unacknowledged messages in the subscription.
    - Format: Google Cloud duration string (e.g., `"604800s"`, `"7d"`, `"168h"`).
  - **`broker.googlepubsub.expiration_ttl`** (min 1d or 0, default: 31 days):
    - Time of inactivity before the subscription is automatically deleted.
    - Set to `"0"` to never expire.
  - **`broker.googlepubsub.enable_message_ordering`** (default: false):
    - Enable ordered message delivery using ordering keys.
    - Messages with the same ordering key are delivered in order.
  - **`broker.googlepubsub.retry_min_backoff`** / **`retry_max_backoff`** (0s-600s):
    - Minimum and maximum delay between delivery retries for failed messages.
  
  **Dead Letter Settings:**
  - **`broker.googlepubsub.dead_letter_topic`**:
    - Topic name for messages that fail delivery after max attempts.
    - The dead letter topic is automatically created if `create_topic_if_missing` is true.
  - **`broker.googlepubsub.dead_letter_max_attempts`** (5-100, default: 5):
    - Maximum number of delivery attempts before sending to the dead letter topic.
  
  **Behavior Flags:**
  - **`broker.googlepubsub.create_topic_if_missing`** (default: false):
    - When true, automatically creates the topic if it doesn't exist.
    - When false (default), fails if the topic doesn't exist.
  - **`broker.googlepubsub.create_subscription_if_missing`** (default: false):
    - When true, automatically creates the subscription if it doesn't exist.
    - When false (default), fails if the subscription doesn't exist.

#### `log_config` (boolean, default: `false`)

When enabled, the library will log the complete configuration (as JSON) when creating a Publisher or Subscriber. This is useful for:
- **Debugging**: Verify that configuration is loaded correctly
- **Troubleshooting**: See the actual configuration values being used (including environment variable overrides)
- **Development**: Understand how configuration precedence works

**Security Note**: Passwords in RabbitMQ URLs are automatically masked (shown as `***`) when logging.

**Example:**
```yaml
log_config: true
```

When enabled, you'll see output like:
```
=== Publisher Configuration (JSON) ===
{
  "log_config": true,
  "broker": {
    "type": "rabbitmq",
    "rabbitmq": {
      "url": "amqp://guest:***@localhost:5672/",
      ...
    }
  },
  ...
}
========================================
```

### Environment Variable Overrides

Any configuration value can be overridden using environment variables. Use dot notation with underscores:

```bash
export BROKER_TYPE=googlepubsub
export BROKER_GOOGLEPUBSUB_PROJECT_ID=my-project
export SUBSCRIBER_PARALLELISM=20
```

<details>
<summary><strong>Programmatic Configuration</strong></summary>

You can also provide configuration programmatically using a map:

```go
appLogger := slog.Default()
metrics := broker.NewMetricsRecorder("my-component", "v1.0.0", prometheus.DefaultRegisterer)
configMap := map[string]string{
    "broker.type": "rabbitmq",
    "broker.rabbitmq.url": "amqp://user:pass@localhost:5672/",
    "subscriber.parallelism": "5",
}

publisher, err := broker.NewPublisher(appLogger, metrics, configMap)
subscriber, err := broker.NewSubscriber(appLogger, "my-subscription", metrics, configMap)
```

</details>

## Prometheus Metrics

The library provides Prometheus metrics via `MetricsRecorder`. All metrics follow the [HyperFleet Metrics Standard](https://github.com/openshift-hyperfleet/architecture/blob/main/hyperfleet/standards/metrics.md) and use the `hyperfleet_broker_` prefix.

A `MetricsRecorder` is required when creating publishers and subscribers:

```go
metrics := broker.NewMetricsRecorder("my-component", "v1.0.0", prometheus.DefaultRegisterer)

publisher, err := broker.NewPublisher(appLogger, metrics)
subscriber, err := broker.NewSubscriber(appLogger, "my-subscription", metrics)
```

### Exported Metrics

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `hyperfleet_broker_messages_consumed_total` | Counter | `topic`, `broker_type`, `component`, `version` | Total messages consumed from the broker |
| `hyperfleet_broker_messages_published_total` | Counter | `topic`, `broker_type`, `component`, `version` | Total messages published to the broker |
| `hyperfleet_broker_errors_total` | Counter | `topic`, `broker_type`, `error_type`, `component`, `version` | Total message processing errors |
| `hyperfleet_broker_message_duration_seconds` | Histogram | `topic`, `broker_type`, `component`, `version` | Duration of message handler execution |

The `broker_type` label carries the configured backend (`rabbitmq`, `googlepubsub`, or `postgres`).

### Error Types

The `error_type` label on `hyperfleet_broker_errors_total` can have the following values:

| Value | Description |
|-------|-------------|
| `conversion` | Failed to convert between CloudEvent and Watermill message format |
| `handler` | The user-provided handler returned an error |
| `publish` | The underlying broker rejected the publish operation |

### Duration Buckets

The `hyperfleet_broker_message_duration_seconds` histogram uses the following buckets (in seconds): `0.1, 0.5, 1, 2, 5, 10, 30, 60, 120`.

## Main Architectural Decisions

### 1. Watermill Abstraction

The RabbitMQ and Google Pub/Sub backends wrap Watermill; the PostgreSQL event log backend implements the same Publisher/Subscriber seam natively. This decision:
- **Reduces complexity**: Users don't need to understand Watermill's internals
- **Provides consistency**: Same API regardless of underlying broker
- **Enables broker switching**: Change brokers by updating configuration

### 2. CloudEvents as First-Class Citizen

All messages are automatically converted to/from CloudEvents format:
- **Standardization**: Ensures compatibility with CloudEvents ecosystem
- **Metadata preservation**: CloudEvents attributes are preserved across broker boundaries
- **Type safety**: Structured event handling with CloudEvents SDK

### 3. Subscription ID Pattern

The subscription ID concept enables two messaging patterns:
- **Load Balancing**: Multiple subscribers with the same subscription ID share messages
- **Fanout**: Subscribers with different subscription IDs each receive all messages

This is implemented differently per broker:
- **RabbitMQ**: Queue names are `{topic}-{subscriptionId}`
- **Google Pub/Sub**: Subscription names are `{subscriptionId}`

### 4. Worker Pool Architecture

Subscribers use a configurable worker pool for parallel message processing:
- **Throughput**: Process multiple messages concurrently
- **Backpressure**: Channel buffering prevents overwhelming workers
- **Isolation**: Each worker processes messages independently

### 5. Configuration Flexibility

Multiple configuration sources with clear precedence:
1. Programmatic map (highest priority)
2. Environment variables
3. Configuration file
4. Defaults (lowest priority)

## Docker Compose Examples

The library includes complete working examples with Docker Compose for RabbitMQ, Google Pub/Sub, and PostgreSQL.

<details>
<summary><strong>RabbitMQ Example</strong></summary>

Navigate to the RabbitMQ example directory:

```bash
cd example/rabbitmq
```

Start all services (RabbitMQ broker, publisher, and two subscribers):

```bash
docker-compose up -d
# or with podman:
podman-compose up -d
```

View logs:

```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f publisher
docker-compose logs -f subscriber1
docker-compose logs -f subscriber2
```

Access RabbitMQ Management UI:
- URL: http://localhost:15672
- Username: `guest`
- Password: `guest`

Stop services:

```bash
docker-compose down -v
```

**What it demonstrates:**
- Publisher publishes CloudEvents to `example-topic` at a fixed interval
- Two subscribers with the same subscription ID (`shared-subscription`) demonstrate load balancing
- Messages are distributed between subscribers (each message goes to only one subscriber)

</details>

<details>
<summary><strong>Google Pub/Sub Example</strong></summary>

Navigate to the Google Pub/Sub example directory:

```bash
cd example/googlepubsub
```

Start all services (Pub/Sub emulator, publisher, and two subscribers):

```bash
docker-compose up -d
# or with podman:
podman-compose up -d
```

View logs:

```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f publisher
docker-compose logs -f subscriber1
docker-compose logs -f subscriber2
```

Stop services:

```bash
docker-compose down -v
```

**What it demonstrates:**
- Publisher publishes CloudEvents to `example-topic` at a fixed interval
- Two subscribers with the same subscription ID share messages (load balancing)
- Google Pub/Sub emulator provides local development environment

</details>

<details>
<summary><strong>PostgreSQL Example</strong></summary>

Navigate to the PostgreSQL example directory:

```bash
cd example/postgres
```

Start PostgreSQL, the `migrate` service that applies the event store migrations, the `maintenance-routine` service that runs the routine once to create the first partitions, the publisher, and two subscribers.

```bash
docker-compose up -d
# or with podman:
podman-compose up -d
```

View logs:

```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f publisher
docker-compose logs -f subscriber1
docker-compose logs -f subscriber2
```

Observe consumer lag directly in SQL:

```bash
docker-compose exec postgres psql -U broker -d event_store -c \
  "SELECT c.topic, c.subscription_id, s.next - 1 - c.acked AS lag FROM event_store.broker_cursors c JOIN event_store.broker_topic_seq s ON s.topic = c.topic;"
```

Stop services:

```bash
docker-compose down -v
```

**What it demonstrates:**
- Publisher publishes CloudEvents to `example-topic` at a fixed interval
- Two subscribers with the same subscription ID reserve disjoint sequence ranges (load balancing)
- The `migrate` service applies the event_store migrations as `event_store_migrate` before the application services start, the way a deployment's init container does; the backend itself creates no schema
- Consumer lag is observable in one SQL query

</details>

### Example Configuration Files

Each example includes a `broker.yaml` file configured for that broker:

- `example/rabbitmq/broker.yaml`: RabbitMQ-specific configuration
- `example/googlepubsub/broker.yaml`: Google Pub/Sub-specific configuration
- `example/postgres/broker.yaml`: PostgreSQL event log configuration

These files are mounted into the containers and used by the publisher and subscriber applications.
## References

- [Watermill Documentation](https://watermill.io/)
- [CloudEvents Specification](https://github.com/cloudevents/spec)
- [RabbitMQ Documentation](https://www.rabbitmq.com/documentation.html)
- [Google Cloud Pub/Sub Documentation](https://cloud.google.com/pubsub/docs)

## Development

### Prerequisites

- Go 1.26 or later
- Docker or Podman
- Make
- [pre-commit](https://pre-commit.com/)

### Install Git Hooks

```bash
make install-hooks
```

This installs pre-commit hooks configured in `.pre-commit-config.yaml` for commit message and code quality validation on every commit.

### Tool Dependency Management

Development tools are pinned in `tools/go.mod` using Go 1.24+ tool directives and invoked via `$(call gotool,<name>)` in the Makefile.

**Managed tools**:
- `golangci-lint` - Code linting

```bash
# Tidy the tools module
make tools

# Verify tool module is clean (used in CI)
make verify-tools
```

Tool versions are tracked in `tools/go.sum` and `tools/go.mod`.

### Running tests in VS Code

As integration tests use testcontainers, they can take a while to execute.
If executing tests from vscode, you can specify this in your `settings.json` for the workspace

```
{
    "go.testEnvVars": {
        "TESTCONTAINERS_RYUK_DISABLED": "true"
    },
    "go.testFlags": [
        "-timeout=5m"
    ]
}
```

# Running RabbitMQ and PubSub emulator in containers

These commands can be used to run containerized versions of RabbitMQ and Google's PubSub emulator

### RabbitMQ

This exposes the administrative UI at http://localhost:8080

```
podman run -d --hostname my-rabbit --name some-rabbit -p 5672:5672 -p 8080:15672 rabbitmq:3-management
```

### Google PubSub emulator

Using the emulator also requires to set some environment variables for the Google golang Driver to use it

```
export PUBSUB_PROJECT_ID=htc-hyperfleet
export PUBSUB_EMULATOR_HOST=localhost:8085

podman run --rm --name pubsub-emulator -d -p 8085:8085 google/cloud-sdk:emulators /bin/bash -c "gcloud beta emulators pubsub start --project=hcm-hyperfleet --host-port='0.0.0.0:8085'"
```


## Sample CloudEvent

A CloudEvent is a standardized way to describe event data. Below is an example of a CloudEvent in JSON format, representing a domain event:

```json
{
  "specversion": "1.0",
  "type": "com.redhat.hyperfleet.cluster.reconcile.v1",
  "source": "/hyperfleet/service/sentinel",
  "id": "00000000-0000-0000-0000-000000000000",
  "time": "2025-10-23T12:00:00Z",
  "datacontenttype": "application/json",
  "data": {
    "id": "11111111-1111-1111-1111-111111111111",
    "kind": "Cluster",
    "href": "https://api.hyperfleet.com/v1/clusters/11111111-1111-1111-1111-111111111111",
    "generation": 5
  }
}
```





