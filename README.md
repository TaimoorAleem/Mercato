# Mesh Market

A distributed e-commerce platform built with Spring Boot microservices, Kafka, Keycloak, and an Angular 18 frontend.

This is the umbrella repository. Each service lives in its own repository and is included here as a **git submodule**, so this repo holds the system-level view — architecture, how the pieces fit together, and how to run the whole thing — while each submodule documents itself.

---

## Repositories

| Submodule | Role | Stack | Port |
|---|---|---|---|
| [`frontend`](https://github.com/TaimoorAleem/frontend) | Browser UI — catalog, ordering, product creation | Angular 18, Tailwind, OIDC | `4200` |
| [`api-gateway`](https://github.com/TaimoorAleem/api-gateway) | Edge routing, JWT validation, CORS, circuit breaking | Spring Cloud Gateway MVC, Spring Security | `9000` |
| [`product-service`](https://github.com/TaimoorAleem/helix) | Product catalog | Spring Boot, MongoDB | `8080` |
| [`order-service`](https://github.com/TaimoorAleem/order-service) | Order placement, stock check, event publishing | Spring Boot, MySQL, Kafka (Avro) | `8081` |
| [`inventory-service`](https://github.com/TaimoorAleem/inventory-service) | Stock availability lookups | Spring Boot, MySQL | `8082` |
| [`notification-service`](https://github.com/TaimoorAleem/notification-service) | Order confirmation emails | Spring Boot, Kafka consumer, SMTP | `8087` |

Infrastructure is defined by whichever service owns it — there is no central compose file:

| Component | Defined in | Port |
|---|---|---|
| Keycloak + its MySQL | `api-gateway` | `8181` |
| MongoDB | `product-service` | `27017` |
| MySQL (orders) | `order-service` | `3307` |
| MySQL (inventory) | `inventory-service` | `3306` |
| Kafka broker + ZooKeeper | `order-service` | `9092` |
| Confluent Schema Registry | `order-service` | `8085` |
| Kafka UI | `order-service` | `8086` |

---

## Architecture

```
                    ┌──────────────────┐
                    │  Angular 18 SPA  │  :4200
                    └────────┬─────────┘
                     OIDC    │ Bearer JWT
              ┌──────────────┼──────────────┐
              ▼              ▼
      ┌──────────────┐  ┌─────────────────────┐
      │  Keycloak    │  │    API Gateway      │  :9000
      │    :8181     │◀─┤ JWT validation      │
      └──────────────┘  │ CORS · CircuitBreak │
                        └──┬────────┬─────────┘
             /api/product  │        │  /api/order
                           ▼        ▼
              ┌──────────────┐   ┌──────────────┐
              │ product-svc  │   │  order-svc   │  :8081
              │    :8080     │   └───┬──────┬───┘
              └──────┬───────┘       │      │
                     │        /api/inventory│ order-placed-event
                     ▼               ▼      ▼
                ┌─────────┐  ┌────────────┐  ┌─────────┐
                │ MongoDB │  │inventory-  │  │  Kafka  │
                │         │  │ svc :8082  │  │  :9092  │
                └─────────┘  └─────┬──────┘  └────┬────┘
                                   ▼              ▼
                              ┌─────────┐  ┌────────────────┐
                              │  MySQL  │  │ notification-  │  :8087
                              │  :3306  │  │   svc          │──▶ SMTP
                              └─────────┘  └────────────────┘
```

### Design decisions

**One entry point.** The SPA only ever talks to the gateway on `:9000`. The gateway validates every JWT against Keycloak and forwards to the right service behind a circuit breaker. The backend services perform no authentication of their own — they trust that they are only reachable through the gateway or from each other.

**Public OIDC client.** The frontend obtains tokens directly from Keycloak using the authorization code flow with refresh-token silent renew. No client secret exists in the browser; the gateway acts purely as an OAuth2 resource server.

**Synchronous where correctness demands it, asynchronous where it doesn't.** `order-service` calls `inventory-service` synchronously, because an order must not be accepted without knowing whether stock exists. It publishes to `notification-service` asynchronously, because email is slow and failure-prone and must never be able to make order placement slow or fail.

**Failures are distinguished, not flattened.** When the inventory call fails, `order-service`'s fallback rethrows rather than returning `false` — returning `false` would be indistinguishable from "out of stock" and would quietly turn an outage into a wrong answer. The two cases surface as different HTTP statuses (`409` vs `503`).

**`skuCode` is the join key.** Products carry it, inventory is keyed by it, and orders reference it. There are no cross-service foreign keys or shared databases.

---

## Request Flow: Placing an Order

1. The SPA authenticates against Keycloak and attaches the access token to every request.
2. `POST :9000/api/order` reaches the gateway, which validates the JWT and forwards to `order-service`.
3. `order-service` validates the payload, then calls `GET :8082/api/inventory?skuCode=…&quantity=…` synchronously, guarded by a circuit breaker (50% failure rate over a 10-call window), 3 retries, and a 3s time limit.
4. Insufficient stock → `409 Conflict`. Inventory unreachable or breaker open → `503 Service Unavailable`.
5. On success the order is persisted to MySQL with a UUID order number and a total of `unit price × quantity`.
6. An Avro `OrderPlacedEvent` is published to the `order-placed-event` Kafka topic.
7. `notification-service` consumes the event and sends a confirmation email over SMTP.

### The event contract

`OrderPlacedEvent` is an Avro record — `orderNumber`, `email`, `firstName`, `lastName`, all non-nullable strings — registered with the Confluent Schema Registry. The `.avsc` is **duplicated byte-for-byte** in `order-service` and `notification-service` under the same namespace (`com.taimoor.order_service.event`), and the Java classes are generated from it at build time. There is no shared artifact, so the two copies must be kept in sync manually.

The user details come from the Keycloak ID token. A user without an email, first name, or last name will break serialisation *after* the order has already been committed.

### Cold-start tuning

The gateway's time limiter is set to **10s** rather than the more natural 3s, and `order-service` pre-creates its Kafka topic at startup instead of relying on broker auto-creation. Both exist for the same reason: on the first order after a cold start, JVM warm-up plus topic auto-creation and leader election pushed `placeOrder` past the original 3s budget.

---

## Getting Started

### Clone with submodules

```bash
git clone --recurse-submodules <this-repo-url>
cd "Mesh Market"
```

Already cloned without them?

```bash
git submodule update --init --recursive
```

### Prerequisites

- Java 21
- Docker & Docker Compose
- Node.js + npm, Angular CLI 18
- An SMTP account for notifications — the defaults target [Mailtrap](https://mailtrap.io) sandbox, which captures mail rather than delivering it

### Startup order

Infrastructure is spread across repositories and the services have real dependencies on each other, so order matters:

```bash
# 1. Keycloak (api-gateway owns it)
cd api-gateway && docker compose up -d

# 2. MongoDB
cd ../product-service && docker compose up -d

# 3. MySQL for inventory
cd ../inventory-service && docker compose up -d

# 4. MySQL + Kafka + Schema Registry + Kafka UI
cd ../order-service && docker compose up -d
```

Then create the env files each service expects (`order-service` and `notification-service` ship a `.env.example`; `inventory-service` does not — its required variables are documented in its README), and start the applications:

```
api-gateway          :9000    ./mvnw spring-boot:run
product-service      :8080    ./mvnw spring-boot:run
inventory-service    :8082    ./mvnw spring-boot:run
order-service        :8081    ./mvnw spring-boot:run
notification-service :8087    ./mvnw spring-boot:run   # needs order-service's Kafka
frontend             :4200    npm install && npm start
```

### One-time Keycloak setup

The gateway validates tokens from the **`master`** realm and the frontend authenticates as client **`angular-client`**. No realm export is committed, so configure this manually at `http://localhost:8181` (`admin` / `admin`):

1. Create a **public** client with client ID `angular-client` in the `master` realm.
2. Enable **Standard flow**.
3. Set valid redirect URIs and web origins to `http://localhost:4200`.
4. Create a test user with **email, first name, and last name** set — all three are required by the order pipeline.

### Seed a working catalog

`inventory-service` seeds stock for four SKUs via Flyway: `iphone_15`, `pixel_8`, `galaxy_26`, `oneplus_12`. Create products in `product-service` using exactly those `skuCode` values, or nothing will be orderable.

### Verify

```bash
# Gateway rejects unauthenticated traffic
curl -i http://localhost:9000/api/product          # → 401

# Breaker state
curl http://localhost:9000/actuator/health | jq
```

Place an order through the UI, then watch `notification-service` logs for `Order Notification email sent!` and check your Mailtrap inbox. Kafka UI at `http://localhost:8086` shows the `order-placed-event` topic directly.

---

## Tech Stack

**Backend** — Spring Boot 3.4 (gateway) and 4.1 (services) on Java 21, Spring Cloud Gateway MVC, Spring Security OAuth2 Resource Server, Spring Data JPA & MongoDB, Flyway, Spring for Apache Kafka, Resilience4j, Lombok

**Frontend** — Angular 18 (standalone components), `angular-auth-oidc-client`, Tailwind CSS, RxJS

**Infrastructure** — Docker Compose, Keycloak 24, MySQL 8, MongoDB 7, Confluent Kafka 7.5 + Schema Registry, Mailtrap

**Testing** — Testcontainers (MySQL, MongoDB, Kafka), REST Assured, JUnit 5

---

## Working With the Submodules

Each submodule is pinned to a specific commit in this repository. Ordinary workflow:

```bash
# Pull the latest commit of every service
git submodule update --remote --merge

# After working inside a submodule, record the new pointer here
cd order-service && git commit -am "…" && git push
cd .. && git add order-service && git commit -m "chore: bump order-service"

# See which submodules have moved or are dirty
git submodule status
```

Changes made *inside* a submodule are not part of this repository until they are committed and pushed in the submodule, and the updated pointer is committed here.

---

## Known Limitations

System-level gaps; each repository documents its own in more detail.

- **Stock is checked but never reserved.** `inventory-service` has no write path, so orders never decrement inventory and the same units can be sold indefinitely.
- **Order persist and event publish are not atomic.** If the Kafka send fails, the order is already committed and no confirmation is ever sent — there is no outbox pattern or compensating action.
- **Pricing is client-supplied.** `order-service` multiplies the price it receives by the quantity without checking it against the catalog.
- **The Avro schema is duplicated** across two repositories with no shared artifact.
- **All service URLs are hardcoded to `localhost`** — in gateway routes, in `order-service`'s inventory client, and in the frontend. There is no service discovery and no environment-based configuration.
- **Notifications have no dead-letter topic and no idempotency**, so a permanently failing event is dropped after retries and a redelivered one sends a duplicate email.
- **Tokens are validated against Keycloak's `master` realm** rather than a dedicated application realm, and no realm export is committed.
- **Tests are thin.** Most are context-load tests; only `product-service` exercises an endpoint end to end.
- **No CI/CD, no Kubernetes manifests, no API documentation, and no observability stack** are present in these repositories.

## License

Personal learning and portfolio project.