# ServiceBroker.Net.TestBench

Non-production ASP.NET Core Linux container providing:

1. **E2E Orchestration REST API** (`/api/testbench/...`, OpenAPI at `/openapi/v1.json`) for `ServiceBroker.Net.Tests` (`[TestCategory("E2E")]`).
2. **Model Context Protocol (MCP) Server** over Streamable HTTP (`/mcp`) for AI Agents.
3. **Liveness Health Check** at `/health/live`.

`ServiceBroker.Net.TestBench` connects to **both** Microsoft SQL Server (inside-view DMV inspection, seeding, guarded fault injection) and `ServiceBroker.Net.Service` (via `ServiceBroker.Net.Client` gRPC + Management HTTP API).

> **Non-Production Only (`NFR-022`):** Never deploy or bundle `ServiceBroker.Net.TestBench` into production environments or inside the `ServiceBroker.Net.Service` image.

## Container Stack

See [`deploy/docker-compose.quickstart.yml`](../../deploy/docker-compose.quickstart.yml), [`deploy/docker-compose.testbench.yml`](../../deploy/docker-compose.testbench.yml), and [`docs/spec/03-architecture.md`](../../docs/spec/03-architecture.md).
