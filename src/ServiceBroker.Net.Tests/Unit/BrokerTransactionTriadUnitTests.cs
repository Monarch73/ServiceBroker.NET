using System.Reflection;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for Wave 1 transaction triad abstractions, DI registration, guard clauses, and transport decoupling.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class BrokerTransactionTriadUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void AddServiceBrokerServiceRegistersIBrokerTransactionFactoryAndResolvesBrokerEngine()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddServiceBrokerService(opt =>
        {
            opt.ConnectionString = "Server=localhost;Database=sb_test_triad;Integrated Security=true;TrustServerCertificate=true;";
        });

        using ServiceProvider provider = services.BuildServiceProvider();

        IBrokerTransactionFactory factory = provider.GetRequiredService<IBrokerTransactionFactory>();
        Assert.IsInstanceOfType<SqlBrokerTransactionFactory>(factory);

        IDialogPool dialogPool = provider.GetRequiredService<IDialogPool>();
        Assert.AreSame(provider.GetRequiredService<DialogPoolManager>(), dialogPool);

        ISubscriptionRegistry subscriptions = provider.GetRequiredService<ISubscriptionRegistry>();
        Assert.AreSame(provider.GetRequiredService<SubscriptionRegistry>(), subscriptions);

        IRequestCoordinator requestCoordinator = provider.GetRequiredService<IRequestCoordinator>();
        Assert.AreSame(provider.GetRequiredService<RequestReplyCoordinator>(), requestCoordinator);

        IReplyEndpointHost replyEndpointHost = provider.GetRequiredService<IReplyEndpointHost>();
        Assert.AreSame(provider.GetRequiredService<ReplyEndpointManager>(), replyEndpointHost);

        BrokerEngine engine = provider.GetRequiredService<BrokerEngine>();
        Assert.AreSame(engine, provider.GetRequiredService<ITopologyStateProvider>());
        Assert.AreSame(engine, provider.GetRequiredService<IBrokerMessageDispatcher>());
    }

    [TestMethod]
    public async Task SqlServiceBrokerTransportRejectsNullOrIncompatibleTransactionContext()
    {
        var transport = new SqlServiceBrokerTransport();
        await using var incompatible = new NonSqlTransactionContext();

        await Assert.ThrowsExactlyAsync<ArgumentNullException>(
            () => transport.BeginDialogAsync(null!, "//a", "//b", "//c", cancellationToken: TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<ArgumentException>(
            () => transport.BeginDialogAsync(incompatible, "//a", "//b", "//c", cancellationToken: TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<ArgumentNullException>(
            () => transport.SendAsync(null!, Guid.NewGuid(), "//m", ReadOnlyMemory<byte>.Empty, TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<ArgumentException>(
            () => transport.SendAsync(incompatible, Guid.NewGuid(), "//m", ReadOnlyMemory<byte>.Empty, TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<ArgumentNullException>(
            () => transport.SendMulticastAsync(null!, [Guid.NewGuid()], "//m", ReadOnlyMemory<byte>.Empty, TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<ArgumentException>(
            () => transport.SendMulticastAsync(incompatible, [Guid.NewGuid()], "//m", ReadOnlyMemory<byte>.Empty, TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<ArgumentNullException>(
            () => transport.ReceiveBatchAsync(null!, "sb", "q_orders", 1, 0, TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<ArgumentException>(
            () => transport.ReceiveBatchAsync(incompatible, "sb", "q_orders", 1, 0, TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<ArgumentNullException>(
            () => transport.EndConversationAsync(null!, Guid.NewGuid(), cancellationToken: TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<ArgumentException>(
            () => transport.EndConversationAsync(incompatible, Guid.NewGuid(), cancellationToken: TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<ArgumentNullException>(
            () => transport.BeginConversationTimerAsync(null!, Guid.NewGuid(), 10, TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<ArgumentException>(
            () => transport.BeginConversationTimerAsync(incompatible, Guid.NewGuid(), 10, TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task SqlBrokerTransactionFactoryGuardsNullArguments()
    {
        Assert.ThrowsExactly<ArgumentNullException>(() => new SqlBrokerTransactionFactory(null!));

        var factory = new SqlBrokerTransactionFactory(new DummySqlConnectionFactory());

        await Assert.ThrowsExactlyAsync<ArgumentNullException>(
            () => factory.ExecuteAutonomousAsync((Func<IBrokerTransactionContext, CancellationToken, Task>)null!, TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<ArgumentNullException>(
            () => factory.ExecuteAutonomousAsync<int>(null!, TestContext.CancellationToken));
    }

    [TestMethod]
    public void TransportContractsDoNotExposeSqlConnectionOrSqlTransaction()
    {
        MethodInfo[] transportMethods = typeof(IServiceBrokerTransport).GetMethods();
        Assert.IsNotEmpty(transportMethods);

        foreach (MethodInfo method in transportMethods)
        {
            foreach (ParameterInfo parameter in method.GetParameters())
            {
                Assert.AreNotEqual(typeof(SqlConnection), parameter.ParameterType, $"{method.Name} must not accept SqlConnection.");
                Assert.AreNotEqual(typeof(SqlTransaction), parameter.ParameterType, $"{method.Name} must not accept SqlTransaction.");
            }
        }

        MethodInfo tryHandle = typeof(ServiceBrokerSystemMessageHandler).GetMethod(nameof(ServiceBrokerSystemMessageHandler.TryHandleAsync))!;
        foreach (ParameterInfo parameter in tryHandle.GetParameters())
        {
            Assert.AreNotEqual(typeof(SqlConnection), parameter.ParameterType);
            Assert.AreNotEqual(typeof(SqlTransaction), parameter.ParameterType);
        }

        Assert.AreEqual(1_000, SqlServiceBrokerTransport.MaxReceiveBatchSize);
    }

    private sealed class NonSqlTransactionContext : IBrokerTransactionContext
    {
        public Task CommitAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task RollbackAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task SafeRollbackAsync() => Task.CompletedTask;

        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) =>
            Task.FromResult(true);

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class DummySqlConnectionFactory : ISqlConnectionFactory
    {
        public ValueTask<SqlConnection> CreateOpenConnectionAsync(CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("Not called in unit test.");

        public string DescribeTarget() => "localhost/sb_test_triad";
    }
}
