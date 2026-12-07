using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Topology;

/// <summary>
/// Immutable, identifier-validated implementation of <see cref="ITopologyModel"/> following <c>SPEC-04</c> naming conventions.
/// </summary>
public sealed class TopologyModel : ITopologyModel
{
    /// <summary>
    /// Current framework metadata schema version stored in <c>[sb].[SchemaVersions]</c>.
    /// </summary>
    public const int CurrentSchemaVersion = 1;

    /// <summary>
    /// Metadata table tracking applied topology schema versions and <c>service_broker_guid</c>.
    /// </summary>
    public const string SchemaVersionsTableName = "SchemaVersions";

    /// <summary>
    /// Metadata table storing durable Pub/Sub subscriptions.
    /// </summary>
    public const string SubscriptionsTableName = "Subscriptions";

    /// <summary>
    /// Metadata table storing pooled dialog handles.
    /// </summary>
    public const string DialogPoolTableName = "DialogPool";

    /// <summary>
    /// Metadata table storing delayed retry payload state keyed by <c>ConversationHandle</c>.
    /// </summary>
    public const string DelayedRetryStateTableName = "DelayedRetryState";

    private static readonly IReadOnlyList<string> FixedMetadataTables =
    [
        SchemaVersionsTableName,
        SubscriptionsTableName,
        DialogPoolTableName,
        DelayedRetryStateTableName,
    ];

    private TopologyModel(
        string schemaName,
        string servicePrefix,
        string brokerServiceName,
        string envelopeMessageTypeUri,
        string dlqMessageTypeUri,
        string controlMessageTypeUri,
        string messagingContractUri,
        string dlqContractUri,
        string retryContractUri,
        string busInitiatorQueueName,
        string busInitiatorServiceUri,
        string retryQueueName,
        string retryServiceUri,
        string? staticReplyQueueName,
        string? staticReplyServiceUri,
        IReadOnlyList<ServiceBrokerMessageTypeDefinition> messageTypes,
        IReadOnlyList<ServiceBrokerContractDefinition> contracts,
        IReadOnlyList<EndpointTopologyModel> endpoints,
        IReadOnlyList<ServiceBrokerQueueDefinition> queues,
        IReadOnlyList<ServiceBrokerServiceDefinition> services)
    {
        SchemaName = schemaName;
        ServicePrefix = servicePrefix;
        BrokerServiceName = brokerServiceName;
        EnvelopeMessageTypeUri = envelopeMessageTypeUri;
        DlqMessageTypeUri = dlqMessageTypeUri;
        ControlMessageTypeUri = controlMessageTypeUri;
        MessagingContractUri = messagingContractUri;
        DlqContractUri = dlqContractUri;
        RetryContractUri = retryContractUri;
        BusInitiatorQueueName = busInitiatorQueueName;
        BusInitiatorServiceUri = busInitiatorServiceUri;
        RetryQueueName = retryQueueName;
        RetryServiceUri = retryServiceUri;
        StaticReplyQueueName = staticReplyQueueName;
        StaticReplyServiceUri = staticReplyServiceUri;
        MessageTypes = messageTypes;
        Contracts = contracts;
        Endpoints = endpoints;
        Queues = queues;
        Services = services;
    }

    /// <inheritdoc />
    public string SchemaName { get; }

    /// <inheritdoc />
    public string ServicePrefix { get; }

    /// <inheritdoc />
    public string BrokerServiceName { get; }

    /// <inheritdoc />
    public string EnvelopeMessageTypeUri { get; }

    /// <inheritdoc />
    public string DlqMessageTypeUri { get; }

    /// <inheritdoc />
    public string ControlMessageTypeUri { get; }

    /// <inheritdoc />
    public string MessagingContractUri { get; }

    /// <inheritdoc />
    public string DlqContractUri { get; }

    /// <inheritdoc />
    public string RetryContractUri { get; }

    /// <inheritdoc />
    public string BusInitiatorQueueName { get; }

    /// <inheritdoc />
    public string BusInitiatorServiceUri { get; }

    /// <inheritdoc />
    public string RetryQueueName { get; }

    /// <inheritdoc />
    public string RetryServiceUri { get; }

    /// <inheritdoc />
    public string? StaticReplyQueueName { get; }

    /// <inheritdoc />
    public string? StaticReplyServiceUri { get; }

    /// <inheritdoc />
    public IReadOnlyList<ServiceBrokerMessageTypeDefinition> MessageTypes { get; }

    /// <inheritdoc />
    public IReadOnlyList<ServiceBrokerContractDefinition> Contracts { get; }

    /// <inheritdoc />
    public IReadOnlyList<string> MetadataTables => FixedMetadataTables;

    /// <inheritdoc />
    public IReadOnlyList<EndpointTopologyModel> Endpoints { get; }

    /// <inheritdoc />
    public IReadOnlyList<ServiceBrokerQueueDefinition> Queues { get; }

    /// <inheritdoc />
    public IReadOnlyList<ServiceBrokerServiceDefinition> Services { get; }

    /// <summary>
    /// Builds and validates a deterministic <see cref="TopologyModel"/> from <see cref="TopologyOptions"/>.
    /// </summary>
    /// <param name="options">The topology configuration options.</param>
    /// <returns>An immutable validated <see cref="TopologyModel"/>.</returns>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when any identifier is invalid or duplicate endpoints exist.</exception>
    public static TopologyModel Build(TopologyOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        string schemaName = SqlIdentifierValidator.ValidateSchemaName(options.SchemaName);
        string servicePrefix = SqlIdentifierValidator.ValidateServicePrefix(options.ServicePrefix);
        string brokerServiceName = SqlIdentifierValidator.ValidateEndpointName(options.BrokerServiceName);

        string envelopeUri = SqlIdentifierValidator.ValidateServiceBrokerUri($"{servicePrefix}/v1/messages/envelope");
        string dlqUri = SqlIdentifierValidator.ValidateServiceBrokerUri($"{servicePrefix}/v1/messages/dlq");
        string controlUri = SqlIdentifierValidator.ValidateServiceBrokerUri($"{servicePrefix}/v1/messages/control");

        string messagingContractUri = SqlIdentifierValidator.ValidateServiceBrokerUri($"{servicePrefix}/v1/contracts/messaging");
        string dlqContractUri = SqlIdentifierValidator.ValidateServiceBrokerUri($"{servicePrefix}/v1/contracts/dlq");
        string retryContractUri = SqlIdentifierValidator.ValidateServiceBrokerUri($"{servicePrefix}/v1/contracts/retry");

        ServiceBrokerMessageTypeDefinition[] messageTypes =
        [
            new(envelopeUri, "NONE"),
            new(dlqUri, "NONE"),
            new(controlUri, "NONE"),
        ];

        ServiceBrokerContractDefinition[] contracts =
        [
            new(
                messagingContractUri,
                [
                    new(envelopeUri, "ANY"),
                    new(controlUri, "ANY"),
                ]),
            new(
                dlqContractUri,
                [
                    new(dlqUri, "INITIATOR"),
                ]),
            new(
                retryContractUri,
                [
                    new(controlUri, "INITIATOR"),
                ]),
        ];

        var queues = new List<ServiceBrokerQueueDefinition>();
        var services = new List<ServiceBrokerServiceDefinition>();

        // 1. Broker initiator bus queue & service (q_{broker}_bus)
        string safeBrokerSuffix = SqlIdentifierValidator.NormalizeEndpointToQueueSuffix(brokerServiceName);
        string busQueueName = SqlIdentifierValidator.ValidateSqlObjectName($"q_{safeBrokerSuffix}_bus");
        string busServiceUri = SqlIdentifierValidator.ValidateServiceBrokerUri($"{servicePrefix}/services/{brokerServiceName}/bus");
        queues.Add(new ServiceBrokerQueueDefinition(schemaName, busQueueName, EnableNativePoisonMessageHandling: true));
        services.Add(new ServiceBrokerServiceDefinition(busServiceUri, schemaName, busQueueName, [messagingContractUri]));

        // 2. Delayed retry timer queue & service (q_retry)
        const string retryQueueName = "q_retry";
        string retryServiceUri = SqlIdentifierValidator.ValidateServiceBrokerUri($"{servicePrefix}/services/system/retry");
        queues.Add(new ServiceBrokerQueueDefinition(schemaName, retryQueueName, EnableNativePoisonMessageHandling: true));
        services.Add(new ServiceBrokerServiceDefinition(retryServiceUri, schemaName, retryQueueName, [retryContractUri]));

        // 3. Optional pre-provisioned static reply queue & service (OQ-03)
        string? staticReplyQueueName = null;
        string? staticReplyServiceUri = null;
        if (!string.IsNullOrWhiteSpace(options.ReplyEndpointName))
        {
            string replySlug = SqlIdentifierValidator.ValidateEndpointName(options.ReplyEndpointName);
            string safeReplySuffix = SqlIdentifierValidator.NormalizeEndpointToQueueSuffix(replySlug);
            staticReplyQueueName = SqlIdentifierValidator.ValidateSqlObjectName($"q_reply_{safeReplySuffix}");
            staticReplyServiceUri = SqlIdentifierValidator.ValidateServiceBrokerUri($"{servicePrefix}/services/{brokerServiceName}/reply/{replySlug}");
            queues.Add(new ServiceBrokerQueueDefinition(schemaName, staticReplyQueueName, EnableNativePoisonMessageHandling: true));
            services.Add(new ServiceBrokerServiceDefinition(staticReplyServiceUri, schemaName, staticReplyQueueName, [messagingContractUri]));
        }

        // 4. Configured receive endpoints (sorted deterministically by EndpointName)
        var seenEndpoints = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var seenQueueNames = new HashSet<string>(
            queues.Select(static q => q.QueueName),
            StringComparer.OrdinalIgnoreCase);

        var endpoints = new List<EndpointTopologyModel>(options.Endpoints.Count);

        foreach (EndpointTopologyDefinition endpoint in options.Endpoints.OrderBy(static e => e.EndpointName, StringComparer.Ordinal))
        {
            ArgumentNullException.ThrowIfNull(endpoint);

            string endpointName = SqlIdentifierValidator.ValidateEndpointName(endpoint.EndpointName);
            if (!seenEndpoints.Add(endpointName))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Duplicate receive endpoint '{endpointName}' configured in topology.");
            }

            string safeSuffix = SqlIdentifierValidator.NormalizeEndpointToQueueSuffix(endpointName);
            string queueName = SqlIdentifierValidator.ValidateSqlObjectName($"q_{safeSuffix}");
            string dlqQueueName = SqlIdentifierValidator.ValidateSqlObjectName($"q_{safeSuffix}_dlq");

            if (!seenQueueNames.Add(queueName) || !seenQueueNames.Add(dlqQueueName))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Endpoint '{endpointName}' produces a colliding SQL queue name ('{queueName}' or '{dlqQueueName}').");
            }

            string serviceUri = SqlIdentifierValidator.ValidateServiceBrokerUri($"{servicePrefix}/services/{endpointName}");
            string dlqServiceUri = SqlIdentifierValidator.ValidateServiceBrokerUri($"{servicePrefix}/services/{endpointName}/dlq");

            endpoints.Add(new EndpointTopologyModel(
                endpointName,
                queueName,
                serviceUri,
                dlqQueueName,
                dlqServiceUri,
                endpoint.EnableNativePoisonMessageHandling));

            queues.Add(new ServiceBrokerQueueDefinition(schemaName, queueName, endpoint.EnableNativePoisonMessageHandling));
            services.Add(new ServiceBrokerServiceDefinition(serviceUri, schemaName, queueName, [messagingContractUri]));

            queues.Add(new ServiceBrokerQueueDefinition(schemaName, dlqQueueName, EnableNativePoisonMessageHandling: true));
            services.Add(new ServiceBrokerServiceDefinition(dlqServiceUri, schemaName, dlqQueueName, [dlqContractUri]));
        }

        return new TopologyModel(
            schemaName,
            servicePrefix,
            brokerServiceName,
            envelopeUri,
            dlqUri,
            controlUri,
            messagingContractUri,
            dlqContractUri,
            retryContractUri,
            busQueueName,
            busServiceUri,
            retryQueueName,
            retryServiceUri,
            staticReplyQueueName,
            staticReplyServiceUri,
            messageTypes,
            contracts,
            endpoints,
            queues,
            services);
    }
}
