namespace ServiceBroker.Net.Service.Topology;

/// <summary>
/// Describes a SQL Server Service Broker <c>MESSAGE TYPE</c> definition.
/// </summary>
/// <param name="Uri">Validated Service Broker message type URI.</param>
/// <param name="Validation">Validation clause (always <c>NONE</c> for v1 UTF-8 JSON envelopes per <c>ADR-002</c>).</param>
public sealed record ServiceBrokerMessageTypeDefinition(string Uri, string Validation = "NONE");

/// <summary>
/// Describes a message type binding inside a Service Broker <c>CONTRACT</c>.
/// </summary>
/// <param name="MessageTypeUri">The bound message type URI.</param>
/// <param name="SentBy">Sender direction (<c>ANY</c>, <c>INITIATOR</c>, or <c>TARGET</c>).</param>
public sealed record ServiceBrokerContractMessageBinding(string MessageTypeUri, string SentBy);

/// <summary>
/// Describes an immutable SQL Server Service Broker <c>CONTRACT</c> definition.
/// </summary>
/// <param name="Uri">Validated Service Broker contract URI.</param>
/// <param name="MessageBindings">Message types and sender directions allowed by the contract.</param>
public sealed record ServiceBrokerContractDefinition(
    string Uri,
    IReadOnlyList<ServiceBrokerContractMessageBinding> MessageBindings);

/// <summary>
/// Describes a native SQL Server Service Broker <c>QUEUE</c> definition.
/// </summary>
/// <param name="SchemaName">Owning SQL schema name.</param>
/// <param name="QueueName">Unqualified SQL queue identifier.</param>
/// <param name="EnableNativePoisonMessageHandling">Whether <c>POISON_MESSAGE_HANDLING (STATUS = ON)</c> is enabled.</param>
public sealed record ServiceBrokerQueueDefinition(
    string SchemaName,
    string QueueName,
    bool EnableNativePoisonMessageHandling = true);

/// <summary>
/// Describes a native SQL Server Service Broker <c>SERVICE</c> bound to a queue and contract(s).
/// </summary>
/// <param name="ServiceUri">Validated Service Broker service URI.</param>
/// <param name="QueueSchemaName">Schema of the backing queue.</param>
/// <param name="QueueName">Unqualified name of the backing queue.</param>
/// <param name="ContractUris">Contracts accepted by this service.</param>
public sealed record ServiceBrokerServiceDefinition(
    string ServiceUri,
    string QueueSchemaName,
    string QueueName,
    IReadOnlyList<string> ContractUris);

/// <summary>
/// Describes a receive endpoint together with its primary and dead-letter queues and services.
/// </summary>
/// <param name="EndpointName">Logical endpoint slug.</param>
/// <param name="QueueName">Primary native queue name.</param>
/// <param name="ServiceUri">Primary native service URI.</param>
/// <param name="DeadLetterQueueName">Paired native DLQ queue name.</param>
/// <param name="DeadLetterServiceUri">Paired native DLQ service URI.</param>
/// <param name="EnableNativePoisonMessageHandling">Whether native poison handling is enabled on the primary queue.</param>
public sealed record EndpointTopologyModel(
    string EndpointName,
    string QueueName,
    string ServiceUri,
    string DeadLetterQueueName,
    string DeadLetterServiceUri,
    bool EnableNativePoisonMessageHandling);

/// <summary>
/// Immutable single source of truth describing all SQL Server Service Broker objects and metadata tables
/// shared by both <c>TopologyProvisioner</c> and <c>TopologyScriptGenerator</c> (<c>ADR-006</c>).
/// </summary>
public interface ITopologyModel
{
    /// <summary>
    /// Gets the validated SQL Server schema name (default <c>sb</c>).
    /// </summary>
    string SchemaName { get; }

    /// <summary>
    /// Gets the validated Service Broker URI prefix (default <c>//servicebroker.net</c>).
    /// </summary>
    string ServicePrefix { get; }

    /// <summary>
    /// Gets the validated broker service name slug (default <c>broker</c>).
    /// </summary>
    string BrokerServiceName { get; }

    /// <summary>
    /// Gets the v1 envelope message type URI.
    /// </summary>
    string EnvelopeMessageTypeUri { get; }

    /// <summary>
    /// Gets the v1 dead-letter message type URI.
    /// </summary>
    string DlqMessageTypeUri { get; }

    /// <summary>
    /// Gets the v1 control message type URI.
    /// </summary>
    string ControlMessageTypeUri { get; }

    /// <summary>
    /// Gets the v1 messaging contract URI.
    /// </summary>
    string MessagingContractUri { get; }

    /// <summary>
    /// Gets the v1 dead-letter contract URI.
    /// </summary>
    string DlqContractUri { get; }

    /// <summary>
    /// Gets the v1 delayed-retry timer contract URI.
    /// </summary>
    string RetryContractUri { get; }

    /// <summary>
    /// Gets the initiator bus queue name.
    /// </summary>
    string BusInitiatorQueueName { get; }

    /// <summary>
    /// Gets the initiator bus service URI.
    /// </summary>
    string BusInitiatorServiceUri { get; }

    /// <summary>
    /// Gets the delayed-retry timer queue name.
    /// </summary>
    string RetryQueueName { get; }

    /// <summary>
    /// Gets the delayed-retry timer service URI.
    /// </summary>
    string RetryServiceUri { get; }

    /// <summary>
    /// Gets the optional pre-provisioned static reply queue name, or <see langword="null"/> if not configured.
    /// </summary>
    string? StaticReplyQueueName { get; }

    /// <summary>
    /// Gets the optional pre-provisioned static reply service URI, or <see langword="null"/> if not configured.
    /// </summary>
    string? StaticReplyServiceUri { get; }

    /// <summary>
    /// Gets all Service Broker <c>MESSAGE TYPE</c> definitions in deterministic order.
    /// </summary>
    IReadOnlyList<ServiceBrokerMessageTypeDefinition> MessageTypes { get; }

    /// <summary>
    /// Gets all Service Broker <c>CONTRACT</c> definitions in deterministic order.
    /// </summary>
    IReadOnlyList<ServiceBrokerContractDefinition> Contracts { get; }

    /// <summary>
    /// Gets all framework metadata table names in <see cref="SchemaName"/> in deterministic order.
    /// </summary>
    IReadOnlyList<string> MetadataTables { get; }

    /// <summary>
    /// Gets all configured receive endpoint topology entries.
    /// </summary>
    IReadOnlyList<EndpointTopologyModel> Endpoints { get; }

    /// <summary>
    /// Gets all native Service Broker <c>QUEUE</c> definitions in deterministic order.
    /// </summary>
    IReadOnlyList<ServiceBrokerQueueDefinition> Queues { get; }

    /// <summary>
    /// Gets all native Service Broker <c>SERVICE</c> definitions in deterministic order.
    /// </summary>
    IReadOnlyList<ServiceBrokerServiceDefinition> Services { get; }
}
