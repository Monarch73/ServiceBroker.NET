using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies <see cref="TopologyModel"/> and <see cref="TopologyScriptGenerator"/> determinism,
/// identifier safety (<c>NFR-010</c>), zero-activation compliance (<c>ADR-010</c>), and offline script hygiene (<c>NFR-020</c>).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class TopologyModelAndScriptGeneratorTests
{
    [TestMethod]
    public void BuildProducesCanonicalObjectNamesAndSortedEndpoints()
    {
        var options = new TopologyOptions
        {
            SchemaName = "sb",
            ServicePrefix = "//servicebroker.net",
            BrokerServiceName = "broker",
            ReplyEndpointName = "pod-0",
        };
        options.Endpoints.Add(new EndpointTopologyDefinition("order-billing", EnableNativePoisonMessageHandling: true));
        options.Endpoints.Add(new EndpointTopologyDefinition("analytics"));

        TopologyModel model = TopologyModel.Build(options);

        Assert.AreEqual("sb", model.SchemaName);
        Assert.AreEqual("//servicebroker.net/v1/messages/envelope", model.EnvelopeMessageTypeUri);
        Assert.AreEqual("//servicebroker.net/v1/messages/dlq", model.DlqMessageTypeUri);
        Assert.AreEqual("//servicebroker.net/v1/messages/control", model.ControlMessageTypeUri);
        Assert.AreEqual("//servicebroker.net/v1/contracts/messaging", model.MessagingContractUri);
        Assert.AreEqual("//servicebroker.net/v1/contracts/dlq", model.DlqContractUri);
        Assert.AreEqual("//servicebroker.net/v1/contracts/retry", model.RetryContractUri);
        Assert.AreEqual("//servicebroker.net/v1/contracts/scheduler", model.SchedulerContractUri);
        Assert.AreEqual("q_broker_bus", model.BusInitiatorQueueName);
        Assert.AreEqual("//servicebroker.net/services/broker/bus", model.BusInitiatorServiceUri);
        Assert.AreEqual("q_retry", model.RetryQueueName);
        Assert.AreEqual("//servicebroker.net/services/system/retry", model.RetryServiceUri);
        Assert.AreEqual("q_scheduler", model.SchedulerQueueName);
        Assert.AreEqual("//servicebroker.net/services/system/scheduler", model.SchedulerServiceUri);
        Assert.AreEqual("q_tsql_initiator", model.TSqlInitiatorQueueName);
        Assert.AreEqual("//servicebroker.net/services/system/tsql-initiator", model.TSqlInitiatorServiceUri);
        Assert.AreEqual("q_reply_pod_0", model.StaticReplyQueueName);
        Assert.AreEqual("//servicebroker.net/services/broker/reply/pod-0", model.StaticReplyServiceUri);

        Assert.AreEqual(6, TopologyModel.CurrentSchemaVersion);
        Assert.AreEqual("2.5.0", TopologyModel.LibraryVersion);
        Assert.AreEqual(3, model.MessageTypes.Count);
        Assert.AreEqual(4, model.Contracts.Count);
        Assert.AreEqual(8, model.MetadataTables.Count);
        Assert.AreEqual(2, model.StoredProcedures.Count);
        Assert.AreEqual("sp_Send", model.StoredProcedures[0]);
        Assert.AreEqual("sp_Publish", model.StoredProcedures[1]);
        Assert.AreEqual(2, model.Endpoints.Count);

        // Sorted deterministically: analytics (default OFF) before order-billing (explicit ON)
        Assert.AreEqual("analytics", model.Endpoints[0].EndpointName);
        Assert.AreEqual("q_analytics", model.Endpoints[0].QueueName);
        Assert.AreEqual("q_analytics_dlq", model.Endpoints[0].DeadLetterQueueName);
        Assert.IsFalse(model.Endpoints[0].EnableNativePoisonMessageHandling);
        Assert.AreEqual("order-billing", model.Endpoints[1].EndpointName);
        Assert.AreEqual("q_order_billing", model.Endpoints[1].QueueName);
        Assert.IsTrue(model.Endpoints[1].EnableNativePoisonMessageHandling);

        // System queues and DLQ queues remain ON
        foreach (string alwaysOnQueue in new[] { "q_broker_bus", "q_retry", "q_scheduler", "q_tsql_initiator", "q_reply_pod_0", "q_analytics_dlq", "q_order_billing_dlq" })
        {
            Assert.IsTrue(
                model.Queues.Single(q => q.QueueName == alwaysOnQueue).EnableNativePoisonMessageHandling,
                $"Queue '{alwaysOnQueue}' must keep POISON_MESSAGE_HANDLING (STATUS = ON).");
        }

        // Queues: bus + retry + scheduler + tsql initiator + static reply + 2 * (primary + dlq) = 9
        Assert.AreEqual(9, model.Queues.Count);
        Assert.AreEqual(9, model.Services.Count);
    }

    [TestMethod]
    public void BuildRejectsDuplicateOrCollidingEndpointNames()
    {
        var duplicateOptions = new TopologyOptions();
        duplicateOptions.Endpoints.Add(new EndpointTopologyDefinition("orders"));
        duplicateOptions.Endpoints.Add(new EndpointTopologyDefinition("orders"));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => TopologyModel.Build(duplicateOptions));

        var collidingOptions = new TopologyOptions();
        collidingOptions.Endpoints.Add(new EndpointTopologyDefinition("order-a"));
        collidingOptions.Endpoints.Add(new EndpointTopologyDefinition("order_a"));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => TopologyModel.Build(collidingOptions));
    }

    [TestMethod]
    public void GenerateProvisioningScriptIsDeterministicCredentialFreeAndHasNoActivation()
    {
        var options = new TopologyOptions { ReplyEndpointName = "svc-0" };
        options.Endpoints.Add(new EndpointTopologyDefinition("orders"));
        options.Endpoints.Add(new EndpointTopologyDefinition("billing", EnableNativePoisonMessageHandling: true));
        TopologyModel model = TopologyModel.Build(options);

        string script1 = TopologyScriptGenerator.GenerateProvisioningScript(model);
        string script2 = TopologyScriptGenerator.GenerateProvisioningScript(model);

        Assert.AreEqual(script1, script2);
        Assert.IsFalse(script1.Contains("ACTIVATION", StringComparison.OrdinalIgnoreCase), "Queues MUST NOT configure SQL internal activation (ADR-010).");
        Assert.IsFalse(script1.Contains("WITH CLEANUP", StringComparison.OrdinalIgnoreCase), "Provisioning scripts MUST NOT contain WITH CLEANUP (ADR-003).");
        Assert.IsFalse(script1.Contains("Password=", StringComparison.OrdinalIgnoreCase), "Offline scripts MUST contain zero credentials (NFR-020).");
        StringAssert.Contains(script1, "sqlcmd -b", StringComparison.Ordinal);
        StringAssert.Contains(script1, "RETENTION = OFF", StringComparison.Ordinal);
        StringAssert.Contains(script1, "POISON_MESSAGE_HANDLING (STATUS = ON)", StringComparison.Ordinal);
        StringAssert.Contains(script1, "POISON_MESSAGE_HANDLING (STATUS = OFF)", StringComparison.Ordinal);
        StringAssert.Contains(script1, "q.name = N'q_orders' AND q.is_poison_message_handling_enabled <> 0", StringComparison.Ordinal);
        StringAssert.Contains(script1, "ALTER QUEUE [sb].[q_orders] WITH POISON_MESSAGE_HANDLING (STATUS = OFF);", StringComparison.Ordinal);
        StringAssert.Contains(script1, "q.name = N'q_billing' AND q.is_poison_message_handling_enabled <> 1", StringComparison.Ordinal);
        StringAssert.Contains(script1, "ALTER QUEUE [sb].[q_billing] WITH POISON_MESSAGE_HANDLING (STATUS = ON);", StringComparison.Ordinal);
        StringAssert.Contains(script1, "q.name = N'q_orders_dlq' AND q.is_poison_message_handling_enabled <> 1", StringComparison.Ordinal);

        IReadOnlyList<string> autoCreateStatements = TopologyScriptGenerator.GenerateProvisioningStatements(model);
        Assert.IsFalse(
            autoCreateStatements.Any(static s => s.Contains("ALTER QUEUE", StringComparison.OrdinalIgnoreCase)),
            "AutoCreate statements executed inside the provisioning transaction must not contain ALTER QUEUE.");
        Assert.IsFalse(
            script1.Contains("ALTER QUEUE [sb].[q_orders] WITH STATUS", StringComparison.OrdinalIgnoreCase),
            "ALTER QUEUE must not modify queue STATUS.");
        Assert.IsFalse(
            script1.Contains("ALTER QUEUE [sb].[q_billing] WITH STATUS", StringComparison.OrdinalIgnoreCase),
            "ALTER QUEUE must not modify queue STATUS.");
        StringAssert.Contains(script1, "CREATE QUEUE [sb].[q_orders]", StringComparison.Ordinal);
        StringAssert.Contains(script1, "CREATE QUEUE [sb].[q_orders_dlq]", StringComparison.Ordinal);
        StringAssert.Contains(script1, "CREATE QUEUE [sb].[q_reply_svc_0]", StringComparison.Ordinal);
        StringAssert.Contains(script1, "CREATE QUEUE [sb].[q_scheduler]", StringComparison.Ordinal);
        StringAssert.Contains(script1, "CREATE CONTRACT [//servicebroker.net/v1/contracts/scheduler]", StringComparison.Ordinal);
        StringAssert.Contains(script1, "CREATE SERVICE [//servicebroker.net/services/system/scheduler]", StringComparison.Ordinal);
        StringAssert.Contains(script1, "CREATE SERVICE [//servicebroker.net/services/orders]", StringComparison.Ordinal);
        StringAssert.Contains(script1, "CREATE TABLE [sb].[ScheduledMessages]", StringComparison.Ordinal);
        StringAssert.Contains(script1, "UQ_sb_ScheduledMessages_ConversationHandle", StringComparison.Ordinal);
        StringAssert.Contains(script1, "IX_sb_ScheduledMessages_Status_ScheduledEnqueueTimeUtc", StringComparison.Ordinal);
        StringAssert.Contains(script1, "CREATE TABLE [sb].[TemporaryEndpoints]", StringComparison.Ordinal);
        StringAssert.Contains(script1, "IX_sb_TemporaryEndpoints_State_ExpiresAtUtc", StringComparison.Ordinal);
        StringAssert.Contains(script1, "CREATE TABLE [sb].[RecurringSchedules]", StringComparison.Ordinal);
        StringAssert.Contains(script1, "[Origin]             TINYINT          NOT NULL DEFAULT (0)", StringComparison.Ordinal);
        StringAssert.Contains(script1, "UX_sb_RecurringSchedules_ConversationHandle", StringComparison.Ordinal);
        StringAssert.Contains(script1, "WHERE [ConversationHandle] IS NOT NULL", StringComparison.Ordinal);
        StringAssert.Contains(script1, "IX_sb_RecurringSchedules_IsPaused_NextFireTimeUtc", StringComparison.Ordinal);
        StringAssert.Contains(script1, "CREATE TABLE [sb].[TSqlDialogPool]", StringComparison.Ordinal);
        StringAssert.Contains(script1, "CREATE QUEUE [sb].[q_tsql_initiator]", StringComparison.Ordinal);
        StringAssert.Contains(script1, "CREATE SERVICE [//servicebroker.net/services/system/tsql-initiator]", StringComparison.Ordinal);
        StringAssert.Contains(script1, "CREATE OR ALTER PROCEDURE [sb].[sp_Send]", StringComparison.Ordinal);
        StringAssert.Contains(script1, "CREATE OR ALTER PROCEDURE [sb].[sp_Publish]", StringComparison.Ordinal);
        StringAssert.Contains(script1, "Schema v6", StringComparison.Ordinal);
    }

    [TestMethod]
    public void GenerateLeastPrivilegeGrantScriptContainsZeroDdlGrantsAndRespectsDlqOption()
    {
        var options = new TopologyOptions();
        options.Endpoints.Add(new EndpointTopologyDefinition("orders"));
        TopologyModel model = TopologyModel.Build(options);

        string grantsWithDlq = TopologyScriptGenerator.GenerateLeastPrivilegeGrantScript(model, "sb_service_runtime", includeDlqReceiveGrant: true);
        string grantsWithoutDlq = TopologyScriptGenerator.GenerateLeastPrivilegeGrantScript(model, "sb_service_runtime", includeDlqReceiveGrant: false);

        StringAssert.Contains(grantsWithDlq, "GRANT RECEIVE ON [sb].[q_orders_dlq] TO [sb_service_runtime];", StringComparison.Ordinal);
        Assert.IsFalse(grantsWithoutDlq.Contains("GRANT RECEIVE ON [sb].[q_orders_dlq]", StringComparison.Ordinal));
        StringAssert.Contains(grantsWithoutDlq, "GRANT RECEIVE ON [sb].[q_orders] TO [sb_service_runtime];", StringComparison.Ordinal);
        StringAssert.Contains(grantsWithoutDlq, "GRANT SEND ON SERVICE::[//servicebroker.net/services/orders/dlq] TO [sb_service_runtime];", StringComparison.Ordinal);
        StringAssert.Contains(grantsWithoutDlq, "GRANT VIEW DEFINITION ON SCHEMA::[sb] TO [sb_service_runtime];", StringComparison.Ordinal);
        StringAssert.Contains(grantsWithoutDlq, "GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[ScheduledMessages] TO [sb_service_runtime];", StringComparison.Ordinal);
        StringAssert.Contains(grantsWithoutDlq, "GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[RecurringSchedules] TO [sb_service_runtime];", StringComparison.Ordinal);
        StringAssert.Contains(grantsWithoutDlq, "GRANT RECEIVE ON [sb].[q_scheduler] TO [sb_service_runtime];", StringComparison.Ordinal);
        StringAssert.Contains(grantsWithoutDlq, "GRANT SEND ON SERVICE::[//servicebroker.net/services/system/scheduler] TO [sb_service_runtime];", StringComparison.Ordinal);
        StringAssert.Contains(grantsWithoutDlq, "GRANT VIEW DEFINITION ON CONTRACT::[//servicebroker.net/v1/contracts/scheduler] TO [sb_service_runtime];", StringComparison.Ordinal);
        Assert.IsFalse(grantsWithDlq.Contains("CREATE QUEUE", StringComparison.OrdinalIgnoreCase));
        Assert.IsFalse(grantsWithDlq.Contains("db_ddladmin", StringComparison.OrdinalIgnoreCase));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => TopologyScriptGenerator.GenerateLeastPrivilegeGrantScript(model, "bad]; DROP TABLE x; --"));
    }

    [TestMethod]
    public void TemporaryEndpointModelAndCreateScriptsDefaultPoisonHandlingOffAndEmitIdempotentAlterQueue()
    {
        var model = TopologyModel.Build(new TopologyOptions());
        EndpointTopologyModel defaultTemp = TopologyModel.BuildTemporaryEndpointModel(
            "//servicebroker.net",
            "tmp-default",
            enableDeadLetterQueue: true);
        EndpointTopologyModel explicitOnTemp = TopologyModel.BuildTemporaryEndpointModel(
            "//servicebroker.net",
            "tmp-explicit",
            enableNativePoisonMessageHandling: true,
            enableDeadLetterQueue: true);

        Assert.IsFalse(defaultTemp.EnableNativePoisonMessageHandling);
        Assert.IsTrue(explicitOnTemp.EnableNativePoisonMessageHandling);

        IReadOnlyList<string> defaultStmts = TopologyScriptGenerator.GenerateTemporaryEndpointCreateStatements(model, defaultTemp);
        StringAssert.Contains(defaultStmts[0], "POISON_MESSAGE_HANDLING (STATUS = OFF);", StringComparison.Ordinal);
        StringAssert.Contains(defaultStmts[0], "is_poison_message_handling_enabled <> 0", StringComparison.Ordinal);
        StringAssert.Contains(defaultStmts[0], "ALTER QUEUE [sb].[q_tmp_default] WITH POISON_MESSAGE_HANDLING (STATUS = OFF);", StringComparison.Ordinal);
        Assert.IsFalse(defaultStmts[0].Contains("ALTER QUEUE [sb].[q_tmp_default] WITH STATUS", StringComparison.OrdinalIgnoreCase));

        StringAssert.Contains(defaultStmts[2], "POISON_MESSAGE_HANDLING (STATUS = ON);", StringComparison.Ordinal);
        StringAssert.Contains(defaultStmts[2], "is_poison_message_handling_enabled <> 1", StringComparison.Ordinal);
        StringAssert.Contains(defaultStmts[2], "ALTER QUEUE [sb].[q_tmp_default_dlq] WITH POISON_MESSAGE_HANDLING (STATUS = ON);", StringComparison.Ordinal);

        IReadOnlyList<string> explicitStmts = TopologyScriptGenerator.GenerateTemporaryEndpointCreateStatements(model, explicitOnTemp);
        StringAssert.Contains(explicitStmts[0], "POISON_MESSAGE_HANDLING (STATUS = ON);", StringComparison.Ordinal);
        StringAssert.Contains(explicitStmts[0], "is_poison_message_handling_enabled <> 1", StringComparison.Ordinal);
        StringAssert.Contains(explicitStmts[0], "ALTER QUEUE [sb].[q_tmp_explicit] WITH POISON_MESSAGE_HANDLING (STATUS = ON);", StringComparison.Ordinal);
    }
}
