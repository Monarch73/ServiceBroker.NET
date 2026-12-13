# Wave 1: `ServiceBroker.Net.Service` Transaction Triad & Transport Decoupling

- **Execution Order:** Wave 1 of 4 (runs **first**, before Wave 2).
- **Subagent:** 1× `dotnet-implementer` (`Workspace: "inherit"`).
- **Prerequisites:** Read [`README.md`](./README.md) and [`.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md).

---

## Goal

Remove sealed `Microsoft.Data.SqlClient` (`SqlConnection`, `SqlTransaction`) parameters from `IServiceBrokerTransport`, `ServiceBrokerSystemMessageHandler`, and `Broker/` transaction callers by introducing a clean transaction triad (`IBrokerTransactionFactory`, `IBrokerConnectionSession`, `IBrokerTransactionContext`) in `ServiceBroker.Net.Service.Transport`.

*(Raw `SqlCommand` persistence queries inside the 6 `Broker/` classes are migrated to `Persistence/` stores in Wave 2; in Wave 1, temporarily unwrap `SqlBrokerTransactionContext` or use `ISqlConnectionFactory` inside those 6 classes only where `SqlCommand` still exists until Wave 2 removes them.)*

---

## Part 1: New `Transport/` Transaction Triad (One Top-Level Type per File)

All files live under `src/ServiceBroker.Net.Service/Transport/` with file-scoped `namespace ServiceBroker.Net.Service.Transport;` and complete XML docs on `public` members:

1. **`IBrokerTransactionContext.cs`** (`public interface IBrokerTransactionContext : IAsyncDisposable`)
   - `Task CommitAsync(CancellationToken cancellationToken = default);`
   - `Task RollbackAsync(CancellationToken cancellationToken = default);`
   - `Task SafeRollbackAsync();` *(swallows `InvalidOperationException` when transaction is already completed/rolled back)*
   - `Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default);`
   - `Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default);`

2. **`IBrokerConnectionSession.cs`** (`public interface IBrokerConnectionSession : IAsyncDisposable`)
   - `bool IsOpen { get; }`
   - `ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default);` *(starts a non-owning `ReadCommitted` transaction tied to this persistent connection—disposing the transaction does NOT dispose the session)*
   - `void ClearPoolOnTransientError(Exception exception);`

3. **`IBrokerTransactionFactory.cs`** (`public interface IBrokerTransactionFactory`)
   - `ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default);`
   - `ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default);` *(owns and disposes both connection and transaction)*
   - `ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default);` *(suppresses ambient `TransactionScope` with `TransactionScopeAsyncFlowOption.Enabled`, owns connection + transaction, and completes the `TransactionScope` upon commit)*
   - `Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default);`
   - `Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default);`

4. **`SqlBrokerTransactionContext.cs`** (`internal sealed class SqlBrokerTransactionContext : IBrokerTransactionContext`)
   - Wraps `SqlConnection`, `SqlTransaction`, optional owned `SqlConnection` (disposed in `DisposeAsync`), and optional `TransactionScope` (completed in `CommitAsync`, disposed in `DisposeAsync`).
   - Exposes `internal SqlConnection Connection { get; }` and `internal SqlTransaction Transaction { get; }`.
   - Delegates savepoints (`SavepointAsync`, `TryRollbackToSavepointAsync`) to `SavepointTransactionManager`.
   - Exposes `internal static SqlBrokerTransactionContext Wrap(SqlConnection connection, SqlTransaction transaction)` (non-owning wrapper for `Management` and integration tests).

5. **`SqlBrokerConnectionSession.cs`** (`internal sealed class SqlBrokerConnectionSession : IBrokerConnectionSession`)
   - Wraps a persistent open `SqlConnection`.
   - Implements `IsOpen => _connection.State == ConnectionState.Open`.
   - Implements `BeginTransactionAsync` (`IsolationLevel.ReadCommitted`, wrapped non-owningly in `SqlBrokerTransactionContext`).
   - Implements `ClearPoolOnTransientError(Exception ex)` using `SqlTransientErrorDetector.ShouldClearConnectionPool(ex)` + `SqlConnection.ClearPool(_connection)` (catching `InvalidOperationException`).

6. **`SqlBrokerTransactionFactory.cs`** (`internal sealed class SqlBrokerTransactionFactory : IBrokerTransactionFactory`)
   - Accepts `ISqlConnectionFactory`.
   - Implements `OpenSessionAsync` (calls `SavepointTransactionManager.EnsureXactAbortOffAsync` when `ensureXactAbortOff` is `true`), `BeginTransactionAsync`, `BeginAutonomousTransactionAsync`, and both `ExecuteAutonomousAsync` overloads (rolling back cleanly on exception).

---

## Part 2: Refactor `Transport/` Contracts & Callers

1. **`IServiceBrokerTransport.cs`**
   - Remove `using Microsoft.Data.SqlClient;`.
   - Replace `(SqlConnection connection, SqlTransaction? transaction, ...)` / `(SqlConnection connection, SqlTransaction transaction, ...)` across all 6 methods (`BeginDialogAsync`, `SendAsync`, `SendMulticastAsync`, `ReceiveBatchAsync`, `EndConversationAsync`, `BeginConversationTimerAsync`) with `IBrokerTransactionContext transaction`.

2. **`SqlServiceBrokerTransport.cs`**
   - Preserve `public const int MaxReceiveBatchSize = 1_000;`.
   - Extract a private `UnwrapContext(IBrokerTransactionContext transaction)` helper returning `SqlBrokerTransactionContext` (throwing `ArgumentException` if an incompatible implementation is supplied).
   - Update all 6 transport methods to extract `(Connection, Transaction)` via `UnwrapContext`.

3. **`ServiceBrokerSystemMessageHandler.cs`**
   - Remove `SqlConnection`/`SqlTransaction` from `TryHandleAsync`, accepting `IBrokerTransactionContext transaction` instead.

4. **DI & Service Callers:**
   - Register `services.AddSingleton<IBrokerTransactionFactory, SqlBrokerTransactionFactory>();` in `ServiceBrokerServiceExtensions.cs`.
   - Update `BrokerEngine` (preserve `_initialized` and `_registeredEndpoints`; inject `IBrokerTransactionFactory`), `EndpointReceiveCoordinator` (use `OpenSessionAsync(ensureXactAbortOff: true)`, `IBrokerTransactionContext` savepoints/commits/rollbacks, and `session.ClearPoolOnTransientError`), `SqlQueueReceiveLoop.RunAsync` (delegate to `IBrokerTransactionFactory` / `IBrokerConnectionSession` / `IBrokerTransactionContext` while keeping `RunCoreAsync` signature intact for `ServiceDuplicationAndConstantsUnitTests.cs:110,173`), `InitiatorBusCleanerWorker`, `DeadLetterRouter`, `DelayedRetryScheduler`, `DelayedRetryWorker`, `DialogPoolManager`, `MulticastPublishEndpoint`, and `ReplyEndpointManager`.
   - Update `Management/ServiceBrokerManagementService.cs` (`ReplayDeadLettersAsync`, `PurgeDeadLettersAsync`, `CleanupOrphanedDialogsAsync`) to pass `SqlBrokerTransactionContext.Wrap(connection, transaction)`—**keeping `WITH CLEANUP` exclusively inside `ServiceBrokerManagementService.cs`**.

---

## Part 3: Test Fakes & Direct Call Site Updates (`src/ServiceBroker.Net.Tests`)

1. **Update all 7 `IServiceBrokerTransport` test fakes across 6 unit test files:**
   - `Unit/Phase10ObservabilityUnitTests.cs:454` (`NoOpSqlTransport`)
   - `Unit/Phase11ManagementAndTestBenchUnitTests.cs:304` (`DummySqlTransport`)
   - `Unit/Phase12ProductionReadinessUnitTests.cs:261` (`DummySqlTransport`)
   - `Unit/Review3ServiceFixesUnitTests.cs:378` (`DialogStateThrowingTransport`) & `:455` (`NoOpTransport`)
   - `Unit/ServiceDuplicationAndConstantsUnitTests.cs:441` (`NoOpTransport`)
   - `Unit/ServiceEngineMajorUnitTests.cs:355` (`NoOpServiceBrokerTransport`)

2. **Update all 5 direct `(SqlConnection, SqlTransaction)` call sites in tests:**
   - `Integration/SqlServiceBrokerTransportIntegrationTests.cs` (`SqlBrokerTransactionContext.Wrap(conn, tx)` or `SqlBrokerTransactionFactory`)
   - `Unit/Review3ServiceFixesUnitTests.cs:144, 171` (pass a lightweight fake `IBrokerTransactionContext` instead of `null!, null!`)
   - `Integration/Review3ServiceFixesIntegrationTests.cs:498, 505, 519, 696, 785, 806`
   - `Integration/Phase8TransactionsAndLeaseIntegrationTests.cs:141`
   - `Integration/Phase11ManagementIntegrationTests.cs:372`

---

## Verification Gate (End of Wave 1)

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes`
3. `dotnet build --no-restore` (zero warnings)
4. `dotnet test --no-build --filter "TestCategory=Unit"` (all unit tests pass; integration test project compiles cleanly)
