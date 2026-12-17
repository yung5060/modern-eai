# Modern EAI

A reactive Enterprise Application Integration (EAI) platform built with **Kotlin 2.4.21**, **Java 21**, **Gradle 9.9.4**, **Spring Boot 4.2.0**, and **Spring Cloud 2026.0.0**.

## Repository Structure

```text
modern-eai/
├── eai-gateway/          # Reactive Spring Cloud Gateway (body/REST routing + Kafka logging)
├── eai-config-server/    # Spring Cloud Config Server serving local YAML configurations
└── config-properties/    # Externalized YAML files served by eai-config-server
    ├── EaiGateway.yaml
    └── EaiGateway-routeInfo.yaml
```

---

## 1. `eai-gateway`

A reactive WebFlux / Spring Cloud Gateway application that dynamically routes incoming legacy fixed-length telegrams and REST API calls to downstream services based on an **Interface ID**, while asynchronously publishing correlated request/response JSON logs to Kafka.

### Ports & Endpoints
* **Gateway traffic:** `8080`
* **Management / Actuator:** `9000` (isolated from gateway traffic; exposes `health`, `info`, `metrics`, `refresh`)

### Routing Modes
All gateway filters are strictly **route-scoped** (no `GlobalFilter`s), overriding `GATEWAY_REQUEST_URL_ATTR` right after `RouteToRequestUrlFilter` (`order = 10001`):

1. **Legacy Fixed-Length Body Routing (`/` — `eai-root-body-routing`)**
   * Buffers the incoming body once and extracts both the **Interface ID** (`[interface-id-offset, +length)`, default `0..10`) and **UUID** (`[uuid-offset, +length)`, default `10..46`) using the configured charset (default `MS949`).
   * Returns `400 Bad Request` if the body is too short or either slice is blank, and `404 Not Found` if the Interface ID is not mapped.
   * Replays the exact, unmodified raw bytes to the resolved downstream URI.

2. **REST Header-Based Routing (`/REST` and `/REST/**` — `eai-rest-header-routing`)**
   * Extracts the **Interface ID** from `X-Interface-Id` and the **UUID** from `X-Uuid` (both configurable; `400 Bad Request` if missing/blank, `404 Not Found` if unmapped).
   * Strips the `/REST` prefix, appends the remaining path to the downstream base URI's path, and merges query strings from both the base URI and incoming request.

### Kafka Request/Response Logging
* Captures request bodies in the routing filters and response bodies via `EaiKafkaLoggingGatewayFilter` (registered before `NettyWriteResponseFilter` at `order = -2`) without modifying bytes forwarded to callers.
* Publishes two plain JSON records per transaction (no Schema Registry), keyed by `uuid`, to topic **`gateway-logs`** on **`oksusu-swamp:9092`**:
  ```json
  {"uuid":"550e8400-e29b-41d4-a716-446655440000","type":"req","body":"..."}
  {"uuid":"550e8400-e29b-41d4-a716-446655440000","type":"res","body":"..."}
  ```
* Dispatches Kafka sends onto a dedicated single-threaded non-blocking scheduler so Kafka latency/outages never block Netty event loops while preserving `req` → `res` order.
* Automatically decompresses `gzip`, `x-gzip`, `br` (Brotli), `zstd`, and `deflate` response bodies for readable log output while forwarding original bytes untouched.

### Dynamic Configuration & Live Refresh
* Connects to `eai-config-server` using `spring.application.name: EaiGateway` and `spring.profiles.include: routeInfo` (`optional:configserver:${CONFIG_SERVER_URI:http://localhost:8888}`).
* `EaiGatewayProperties` is `@RefreshScope`: route tables, header offsets/lengths/charset, REST headers, and Kafka logging settings reload live without restart via:
  ```bash
  curl -X POST http://localhost:9000/actuator/refresh
  ```

### Key Properties & Environment Variables
| Setting / Env Var | Default | Description |
| --- | --- | --- |
| `CONFIG_SERVER_URI` | `http://localhost:8888` | Spring Cloud Config Server URL |
| `KAFKA_BOOTSTRAP_SERVERS` | `oksusu-swamp:9092` | External Kafka bootstrap servers |
| `eai.gateway.header.interface-id-offset` / `length` | `0` / `10` | Byte range for fixed-length Interface ID |
| `eai.gateway.header.uuid-offset` / `length` | `10` / `36` | Byte range for fixed-length UUID |
| `eai.gateway.header.charset` | `MS949` | Charset for legacy fixed-length payloads |
| `eai.gateway.rest.path-prefix` | `/REST` | Incoming REST URL prefix stripped before forwarding |
| `eai.gateway.rest.interface-id-header` / `uuid-header` | `X-Interface-Id` / `X-Uuid` | Required headers for REST routing & log correlation |
| `eai.gateway.kafka.enabled` / `topic` | `true` / `gateway-logs` | Toggle and target topic for Kafka JSON logs |
| `eai.gateway.routes.<INTERFACE_ID>` | `{}` | Mapping from Interface ID to downstream URI |

### Build, Test & Sample Request
```bash
# Run tests (includes @EmbeddedKafka and mock Config Server integration tests)
cd eai-gateway
./gradlew test        # Windows: .\gradlew.bat test

# Run gateway
./gradlew bootRun     # Windows: .\gradlew.bat bootRun

# Test REST routing against SWAPI (IF_SWAPI01)
curl -i \
  -H "X-Interface-Id: IF_SWAPI01" \
  -H "X-Uuid: 550e8400-e29b-41d4-a716-446655440000" \
  "http://localhost:8080/REST/1"
```

---

## 2. `eai-config-server`

A Spring Cloud Config Server (`@EnableConfigServer`) backed by **Git** by default, serving `config-properties/` directly from `https://github.com/yung5060/modern-eai.git` (`main` branch). An optional `native` profile is also configured for local filesystem development.

### Port & Endpoints
* **Server port:** `8888` (graceful shutdown enabled)
* **Config endpoints:**
  * `GET /EaiGateway/default` — serves `config-properties/EaiGateway.yaml`
  * `GET /EaiGateway/routeInfo` — serves `config-properties/EaiGateway-routeInfo.yaml` overlaid on `config-properties/EaiGateway.yaml`
* **Actuator endpoints:** `/actuator/health`, `/actuator/info`

### Served Configuration Files (`config-properties/`)
* **`EaiGateway.yaml`**: Base gateway settings (`root-path`, fixed-length `header.*`, `rest.*`, and `kafka.*`).
* **`EaiGateway-routeInfo.yaml`**: Interface ID to downstream URI mappings (`eai.gateway.routes.*`), including `IF_ACCT_01`, `IF_CARD_02`, `IF_REST_01`, and `IF_SWAPI01` (`https://www.swapi.tech/api/people`).

### Key Environment Variables
| Env Var | Default | Description |
| --- | --- | --- |
| `CONFIG_GIT_URI` | `https://github.com/yung5060/modern-eai.git` | Git repository URI served by Config Server |
| `CONFIG_GIT_DEFAULT_LABEL` | `main` | Git branch/tag/commit label |
| `CONFIG_GIT_SEARCH_PATHS` | `config-properties` | Subdirectory inside the Git repo containing YAML files |
| `CONFIG_PROPERTIES_LOCATION` | `file:../config-properties/,file:./config-properties/` | Local search locations when running with `--spring.profiles.active=native` |

### Build & Run
```bash
# Run tests
cd eai-config-server
./gradlew test        # Windows: .\gradlew.bat test

# Run Config Server (GitHub backend)
./gradlew bootRun     # Windows: .\gradlew.bat bootRun

# Run Config Server (local filesystem mode)
./gradlew bootRun --args='--spring.profiles.active=native'
```

---

## Quick Start (Running Both Modules)

1. Start **`eai-config-server`** on port `8888`.
2. Start **`eai-gateway`** on port `8080` (management port `9000`); it automatically fetches `EaiGateway.yaml` and `EaiGateway-routeInfo.yaml`.
3. Edit `config-properties/EaiGateway-routeInfo.yaml` as needed and apply changes live without restarting the gateway:
   ```bash
   curl -X POST http://localhost:9000/actuator/refresh
   ```
