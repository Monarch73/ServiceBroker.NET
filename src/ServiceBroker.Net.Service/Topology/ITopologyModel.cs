namespace ServiceBroker.Net.Service.Topology;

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
    /// Gets the v1 scheduled-message timer contract URI.
    /// </summary>
    string SchedulerContractUri { get; }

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
    /// Gets the scheduled-message timer queue name.
    /// </summary>
    string SchedulerQueueName { get; }

    /// <summary>
    /// Gets the scheduled-message timer service URI.
    /// </summary>
    string SchedulerServiceUri { get; }

    /// <summary>
    /// Gets the T-SQL native enqueue bridge initiator queue name.
    /// </summary>
    string TSqlInitiatorQueueName { get; }

    /// <summary>
    /// Gets the T-SQL native enqueue bridge initiator service URI.
    /// </summary>
    string TSqlInitiatorServiceUri { get; }

    /// <summary>
    /// Gets the maximum allowed encoded UTF-8 message size in bytes enforced by native T-SQL enqueue procedures.
    /// </summary>
    int MaxMessageSizeBytes { get; }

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
    /// Gets all framework stored procedure names in <see cref="SchemaName"/> in deterministic order.
    /// </summary>
    IReadOnlyList<string> StoredProcedures { get; }

    /// <summary>
    /// Gets all framework scalar function names in <see cref="SchemaName"/> in deterministic order.
    /// </summary>
    IReadOnlyList<string> ScalarFunctions { get; }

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
