# 16 — Multi-Tenancy & Virtual Hosts (`vhosts`)

| Field | Value |
| :--- | :--- |
| **Priority** | **#16** (`v3.0` Scale, Isolation & Polyglot) |
| **Estimated Adoption Multiplier** | **5.5 / 10** — Important for SaaS platforms and shared central enterprise broker clusters serving multiple independent teams/environments from a single `ServiceBroker.Net.Service` deployment. |
| **Relative Effort** | `L–XL` |
| **Target Projects / Packages** | `ServiceBroker.Net.Client`, `ServiceBroker.Net.Service` (`Configuration`, `Infrastructure`, `Broker`, `Grpc`, `Management`, `WebUi`). |
| **Dependencies** | [`04-grpc-auth-and-endpoint-acls.md`](./04-grpc-auth-and-endpoint-acls.md), [`06-authenticated-management-and-rbac.md`](./06-authenticated-management-and-rbac.md). |
| **Breaking-Change Risk** | Medium (introduces scoped engine registry per vhost; default `"/"` vhost preserves 100% backward compatibility). |

---

## 1. Problem & RabbitMQ / MassTransit Parity Gap

RabbitMQ virtual hosts (`vhosts`) let one cluster host completely isolated namespaces (`prod-orders`, `staging-orders`, `tenant-a`) with separate queues, exchanges, and user permissions. Today, each `ServiceBroker.Net.Service` instance binds to a single SQL Server connection string + single schema (`sb`), forcing teams to run N separate container deployments for N tenants/environments.

---

## 2. Architecture & Design

Introduce **`BrokerHostRegistry`** managing isolated **`BrokerVirtualHost`** runtime containers (each with its own `ISqlConnectionFactory`, `TopologyModel`, `DialogPoolManager`, `SubscriptionRegistry`, `BrokerEngine`, `ReceivePipelineState`, and background workers):

### Isolation Modes (Configurable per Virtual Host)
1. **Schema Isolation (Lightweight):** Same SQL Server database, distinct schema (e.g., `sb_team_a`, `sb_team_b`) + distinct `ServicePrefix` (`//servicebroker.net/team-a`).
2. **Database Isolation (Strict):** Separate SQL Server database / connection string per vhost (full backup, encryption, and blast-radius isolation).

### Wire & Routing Integration
- **gRPC (`:5001`):** Optional metadata header `x-sb-vhost` (defaults to `"/"` when omitted — 100% backward compatible).
- **Client SDK:** `opt.VirtualHost = "orders-staging"` on `ServiceBrokerClientOptions`.
- **Management REST API (`:5000`):** Keep `/api/v1/...` targeting default vhost `"/"`, and add `/api/v1/vhosts/{vhost}/...` plus `GET /api/v1/vhosts` listing configured vhosts.
- **WebUI (`/`):** Dropdown vhost selector persisted in URL query/hash, showing only vhosts permitted by the authenticated user's RBAC claims.
- **Security (Features `04` & `06`):** Bind principals/roles to explicit `AllowedVirtualHosts` arrays; reject cross-vhost access with `PermissionDenied` / `403 Forbidden`.

---

## 3. Configuration Example

```json
{
  "ServiceBroker": {
    "VirtualHosts": {
      "/": {
        "ConnectionStringName": "ServiceBroker",
        "SchemaName": "sb"
      },
      "billing": {
        "ConnectionStringName": "ServiceBrokerBilling",
        "SchemaName": "sb",
        "MaxTotalSqlReceiveWorkers": 16
      },
      "sandbox": {
        "ConnectionStringName": "ServiceBroker",
        "SchemaName": "sb_sandbox",
        "ServicePrefix": "//servicebroker.net/sandbox",
        "MaxTotalSqlReceiveWorkers": 8
      }
    }
  }
}
```

---

## 4. Ordered Implementation Waves

1. **Wave 1 — `VirtualHostOptions` & `BrokerVirtualHost` Extraction (`Service`):**
   - Encapsulate current singleton broker graph inside a scoped/keyed `BrokerVirtualHost` built from `VirtualHostOptions` + `BrokerHostRegistry` (preserving single-vhost DI defaults when `VirtualHosts` is empty).
   - Validate no duplicate `(ConnectionString, SchemaName)` or colliding `ServicePrefix` across vhosts at startup.
2. **Wave 2 — gRPC Header Resolution & Tenant ACLs:**
   - Add `x-sb-vhost` resolution in gRPC interceptor (before authorization check in Feature `04`).
   - Enforce `AllowedVirtualHosts` in both gRPC and Management RBAC.
3. **Wave 3 — Management API, Health & WebUI:**
   - Expose `/api/v1/vhosts` and `/api/v1/vhosts/{vhost}/...`; report per-vhost status in `/health/ready`.
   - Add vhost switcher to `WebUi/monitoring.html`.
4. **Wave 4 — Client Option, Tests & Review:**
   - Add `ServiceBrokerClientOptions.VirtualHost` and `x-sb-vhost` header injection.
   - Integration tests verifying complete isolation (same endpoint name `orders` in vhost `a` and vhost `b` never cross-talk or leak subscriptions/DLQs).

---

## 5. Risks & Guardrails

- **Connection Pool Multiplication:** Sum `MaxTotalSqlReceiveWorkers + 3` across **all** vhosts sharing the same SQL database connection string inside `ConnectionPoolGuard` to prevent silent pool starvation!
- **Memory & Worker Budget:** Enforce per-vhost `MaxTotalSqlReceiveWorkers` and `MaxDialogPoolSize` caps.
- **No Dynamic Runtime VHost Creation Initially:** Keep vhosts statically configured in v3.0 (reloads/restart) to avoid uncontrolled runtime connection pool and DDL sprawl.

---

## 6. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit** | Default `"/"` routing, collision detection (`SchemaName` / `ServicePrefix`), cross-vhost `ConnectionPoolGuard` sum validation, ACL denies principal accessing unauthorized vhost. |
| **Integration (SQL Server)** | Two vhosts (one schema-isolated, one database-isolated) both define endpoint `orders` and event `OrderSubmitted`: messages, subscriptions, DLQs, and diagnostics stay 100% isolated. |
