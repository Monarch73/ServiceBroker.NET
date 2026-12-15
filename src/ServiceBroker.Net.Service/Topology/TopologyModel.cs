using System.Diagnostics.CodeAnalysis;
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
    /// Default SQL Server schema owning Service Broker queues and metadata tables.
    /// </summary>
    public const string DefaultSchemaName = ServiceBrokerServiceDefaults.DefaultSchemaName;

    /// <summary>
    /// Default Service Broker URI prefix.
    /// </summary>
    public const string DefaultServicePrefix = ServiceBrokerServiceDefaults.DefaultServicePrefix;

    /// <summary>
    /// Default logical broker service name slug.
    /// </summary>
    public const string DefaultBrokerServiceName = ServiceBrokerServiceDefaults.DefaultBrokerServiceName;

    /// <summary>
    /// Canonical library version recorded in <c>[sb].[SchemaVersions]</c> and provisioning scripts.
    /// </summary>
    public const string LibraryVersion = "2.0.0";

    /// <summary>
    /// Canonical schema version description recorded in <c>[sb].[SchemaVersions]</c>.
    /// </summary>
    public const string InitialSchemaDescription = "Initial ServiceBroker.NET v2.0 topology";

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

    /// <summary>
    /// SQL Server queue name prefix for Service Broker queues.
    /// </summary>
    public const string QueuePrefix = "q_";

    /// <summary>
    /// SQL Server queue name suffix for native dead-letter queues.
    /// </summary>
    public const string DeadLetterQueueSuffix = "_dlq";

    /// <summary>
    /// SQL Server queue name prefix for Request/Response reply queues.
    /// </summary>
    public const string ReplyQueuePrefix = "q_reply_";

    /// <summary>
    /// Default SQL Server queue name for delayed conversation timer redeliveries.
    /// </summary>
    public const string DefaultRetryQueueName = "q_retry";

    /// <summary>
    /// Service Broker URI path segment preceding logical service slugs.
    /// </summary>
    public const string ServicesPathSegment = "/services/";

    /// <summary>
    /// Service Broker URI suffix for native dead-letter services.
    /// </summary>
    public const string DeadLetterServiceSuffix = "/dlq";

    /// <summary>
    /// Service Broker <c>MESSAGE TYPE</c> validation clause <c>NONE</c>.
    /// </summary>
    public const string ValidationNone = "NONE";

    /// <summary>
    /// Service Broker <c>MESSAGE TYPE</c> validation clause <c>EMPTY</c>.
    /// </summary>
    public const string ValidationEmpty = "EMPTY";

    /// <summary>
    /// Service Broker <c>MESSAGE TYPE</c> validation clause <c>WELL_FORMED_XML</c>.
    /// </summary>
    public const string ValidationWellFormedXml = "WELL_FORMED_XML";

    /// <summary>
    /// Service Broker <c>CONTRACT</c> sender clause <c>INITIATOR</c>.
    /// </summary>
    public const string SentByInitiator = "INITIATOR";

    /// <summary>
    /// Service Broker <c>CONTRACT</c> sender clause <c>TARGET</c>.
    /// </summary>
    public const string SentByTarget = "TARGET";

    /// <summary>
    /// Service Broker <c>CONTRACT</c> sender clause <c>ANY</c>.
    /// </summary>
    public const string SentByAny = "ANY";

    private const string BusQueueSuffix = "_bus";
    private const string BusServiceSegment = "/bus";
    private const string ReplyServiceSegment = "/reply/";
    private const string EnvelopeMessageTypePath = "/v1/messages/envelope";
    private const string DlqMessageTypePath = "/v1/messages/dlq";
    private const string ControlMessageTypePath = "/v1/messages/control";
    private const string MessagingContractPath = "/v1/contracts/messaging";
    private const string DlqContractPath = "/v1/contracts/dlq";
    private const string RetryContractPath = "/v1/contracts/retry";
    private const string RetryServicePath = "/services/system/retry";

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

        string envelopeUri = SqlIdentifierValidator.ValidateServiceBrokerUri($"{servicePrefix}{EnvelopeMessageTypePath}");
        string dlqUri = SqlIdentifierValidator.ValidateServiceBrokerUri($"{servicePrefix}{DlqMessageTypePath}");
        string controlUri = SqlIdentifierValidator.ValidateServiceBrokerUri($"{servicePrefix}{ControlMessageTypePath}");

        string messagingContractUri = SqlIdentifierValidator.ValidateServiceBrokerUri($"{servicePrefix}{MessagingContractPath}");
        string dlqContractUri = SqlIdentifierValidator.ValidateServiceBrokerUri($"{servicePrefix}{DlqContractPath}");
        string retryContractUri = SqlIdentifierValidator.ValidateServiceBrokerUri($"{servicePrefix}{RetryContractPath}");

        ServiceBrokerMessageTypeDefinition[] messageTypes =
        [
            new(envelopeUri, ValidationNone),
            new(dlqUri, ValidationNone),
            new(controlUri, ValidationNone),
        ];

        ServiceBrokerContractDefinition[] contracts =
        [
            new(
                messagingContractUri,
                [
                    new(envelopeUri, SentByAny),
                    new(controlUri, SentByAny),
                ]),
            new(
                dlqContractUri,
                [
                    new(dlqUri, SentByInitiator),
                ]),
            new(
                retryContractUri,
                [
                    new(controlUri, SentByInitiator),
                ]),
        ];

        var queues = new List<ServiceBrokerQueueDefinition>();
        var services = new List<ServiceBrokerServiceDefinition>();

        // 1. Broker initiator bus queue & service (q_{broker}_bus)
        string busQueueName = FormatBusQueueName(brokerServiceName);
        string busServiceUri = FormatBusServiceUri(servicePrefix, brokerServiceName);
        queues.Add(new ServiceBrokerQueueDefinition(schemaName, busQueueName, EnableNativePoisonMessageHandling: true));
        services.Add(new ServiceBrokerServiceDefinition(busServiceUri, schemaName, busQueueName, [messagingContractUri]));

        // 2. Delayed retry timer queue & service (q_retry)
        string retryServiceUri = SqlIdentifierValidator.ValidateServiceBrokerUri($"{servicePrefix}{RetryServicePath}");
        queues.Add(new ServiceBrokerQueueDefinition(schemaName, DefaultRetryQueueName, EnableNativePoisonMessageHandling: true));
        services.Add(new ServiceBrokerServiceDefinition(retryServiceUri, schemaName, DefaultRetryQueueName, [retryContractUri]));

        // 3. Optional pre-provisioned static reply queue & service (OQ-03)
        string? staticReplyQueueName = null;
        string? staticReplyServiceUri = null;
        if (!string.IsNullOrWhiteSpace(options.ReplyEndpointName))
        {
            string replySlug = SqlIdentifierValidator.ValidateEndpointName(options.ReplyEndpointName);
            staticReplyQueueName = FormatReplyQueueName(replySlug);
            staticReplyServiceUri = FormatReplyServiceUri(servicePrefix, brokerServiceName, replySlug);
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

            EndpointTopologyModel endpointModel = BuildEndpointModel(
                servicePrefix,
                endpoint.EndpointName,
                endpoint.EnableNativePoisonMessageHandling);

            if (!seenEndpoints.Add(endpointModel.EndpointName))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Duplicate receive endpoint '{endpointModel.EndpointName}' configured in topology.");
            }

            if (!seenQueueNames.Add(endpointModel.QueueName) || !seenQueueNames.Add(endpointModel.DeadLetterQueueName))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Endpoint '{endpointModel.EndpointName}' produces a colliding SQL queue name ('{endpointModel.QueueName}' or '{endpointModel.DeadLetterQueueName}').");
            }

            endpoints.Add(endpointModel);

            queues.Add(new ServiceBrokerQueueDefinition(schemaName, endpointModel.QueueName, endpointModel.EnableNativePoisonMessageHandling));
            services.Add(new ServiceBrokerServiceDefinition(endpointModel.ServiceUri, schemaName, endpointModel.QueueName, [messagingContractUri]));

            queues.Add(new ServiceBrokerQueueDefinition(schemaName, endpointModel.DeadLetterQueueName, EnableNativePoisonMessageHandling: true));
            services.Add(new ServiceBrokerServiceDefinition(endpointModel.DeadLetterServiceUri, schemaName, endpointModel.DeadLetterQueueName, [dlqContractUri]));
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
            DefaultRetryQueueName,
            retryServiceUri,
            staticReplyQueueName,
            staticReplyServiceUri,
            messageTypes,
            contracts,
            endpoints,
            queues,
            services);
    }

    /// <summary>
    /// Formats and validates the primary SQL queue name for <paramref name="endpointName"/> (<c>q_{endpoint}</c>).
    /// </summary>
    public static string FormatEndpointQueueName(string endpointName)
    {
        string safeSuffix = SqlIdentifierValidator.NormalizeEndpointToQueueSuffix(endpointName);
        return SqlIdentifierValidator.ValidateSqlObjectName($"{QueuePrefix}{safeSuffix}");
    }

    /// <summary>
    /// Formats and validates the native dead-letter SQL queue name for <paramref name="endpointName"/> (<c>q_{endpoint}_dlq</c>).
    /// </summary>
    public static string FormatEndpointDeadLetterQueueName(string endpointName)
    {
        string safeSuffix = SqlIdentifierValidator.NormalizeEndpointToQueueSuffix(endpointName);
        return SqlIdentifierValidator.ValidateSqlObjectName($"{QueuePrefix}{safeSuffix}{DeadLetterQueueSuffix}");
    }

    /// <summary>
    /// Formats and validates the primary Service Broker service URI for <paramref name="endpointName"/>.
    /// </summary>
    public static string FormatEndpointServiceUri(string servicePrefix, string endpointName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(servicePrefix);
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        return SqlIdentifierValidator.ValidateServiceBrokerUri(
            $"{servicePrefix.TrimEnd('/')}{ServicesPathSegment}{validEndpoint}");
    }

    /// <summary>
    /// Formats and validates the native dead-letter Service Broker service URI for <paramref name="endpointName"/>.
    /// </summary>
    public static string FormatEndpointDeadLetterServiceUri(string servicePrefix, string endpointName) =>
        SqlIdentifierValidator.ValidateServiceBrokerUri(
            $"{FormatEndpointServiceUri(servicePrefix, endpointName)}{DeadLetterServiceSuffix}");

    /// <summary>
    /// Formats and validates a Request/Response reply SQL queue name (<c>q_reply_{slug}</c>).
    /// </summary>
    public static string FormatReplyQueueName(string replySlug)
    {
        string safeSuffix = SqlIdentifierValidator.NormalizeEndpointToQueueSuffix(replySlug);
        return SqlIdentifierValidator.ValidateSqlObjectName($"{ReplyQueuePrefix}{safeSuffix}");
    }

    /// <summary>
    /// Formats and validates a Request/Response reply Service Broker service URI.
    /// </summary>
    public static string FormatReplyServiceUri(string servicePrefix, string brokerServiceName, string replySlug)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(servicePrefix);
        string validBroker = SqlIdentifierValidator.ValidateEndpointName(brokerServiceName);
        string validSlug = SqlIdentifierValidator.ValidateEndpointName(replySlug);
        return SqlIdentifierValidator.ValidateServiceBrokerUri(
            $"{servicePrefix.TrimEnd('/')}{ServicesPathSegment}{validBroker}{ReplyServiceSegment}{validSlug}");
    }

    /// <summary>
    /// Formats and validates the broker initiator bus SQL queue name (<c>q_{broker}_bus</c>).
    /// </summary>
    public static string FormatBusQueueName(string brokerServiceName)
    {
        string safeSuffix = SqlIdentifierValidator.NormalizeEndpointToQueueSuffix(brokerServiceName);
        return SqlIdentifierValidator.ValidateSqlObjectName($"{QueuePrefix}{safeSuffix}{BusQueueSuffix}");
    }

    /// <summary>
    /// Formats and validates the broker initiator bus Service Broker service URI.
    /// </summary>
    public static string FormatBusServiceUri(string servicePrefix, string brokerServiceName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(servicePrefix);
        string validBroker = SqlIdentifierValidator.ValidateEndpointName(brokerServiceName);
        return SqlIdentifierValidator.ValidateServiceBrokerUri(
            $"{servicePrefix.TrimEnd('/')}{ServicesPathSegment}{validBroker}{BusServiceSegment}");
    }

    /// <summary>
    /// Builds a validated <see cref="EndpointTopologyModel"/> for <paramref name="endpointName"/>.
    /// </summary>
    public static EndpointTopologyModel BuildEndpointModel(
        string servicePrefix,
        string endpointName,
        bool enableNativePoisonMessageHandling = true)
    {
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        return new EndpointTopologyModel(
            validEndpoint,
            FormatEndpointQueueName(validEndpoint),
            FormatEndpointServiceUri(servicePrefix, validEndpoint),
            FormatEndpointDeadLetterQueueName(validEndpoint),
            FormatEndpointDeadLetterServiceUri(servicePrefix, validEndpoint),
            enableNativePoisonMessageHandling);
    }

    /// <summary>
    /// Returns <see langword="true"/> when <paramref name="queueName"/> follows the dead-letter queue suffix convention.
    /// </summary>
    public static bool IsDeadLetterQueueName(string queueName) =>
        !string.IsNullOrWhiteSpace(queueName)
        && queueName.EndsWith(DeadLetterQueueSuffix, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// Returns <see langword="true"/> when <paramref name="queueName"/> follows the reply queue prefix convention.
    /// </summary>
    public static bool IsReplyQueueName(string queueName) =>
        !string.IsNullOrWhiteSpace(queueName)
        && queueName.StartsWith(ReplyQueuePrefix, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// Extracts the logical endpoint slug from a Service Broker service URI or SQL queue name.
    /// </summary>
    public static string ExtractEndpointNameFromServiceOrQueue(
        string queueName,
        string? serviceUri,
        string servicePrefix)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queueName);
        ArgumentException.ThrowIfNullOrWhiteSpace(servicePrefix);

        string servicesPrefix = $"{servicePrefix.TrimEnd('/')}{ServicesPathSegment}";
        if (!string.IsNullOrWhiteSpace(serviceUri)
            && serviceUri.StartsWith(servicesPrefix, StringComparison.OrdinalIgnoreCase))
        {
            string segment = serviceUri[servicesPrefix.Length..];
            if (segment.EndsWith(DeadLetterServiceSuffix, StringComparison.OrdinalIgnoreCase))
            {
                segment = segment[..^DeadLetterServiceSuffix.Length];
            }

            if (!string.IsNullOrWhiteSpace(segment))
            {
                return segment;
            }
        }

        return queueName.StartsWith(QueuePrefix, StringComparison.OrdinalIgnoreCase)
            ? queueName[QueuePrefix.Length..]
            : queueName;
    }

    /// <summary>
    /// Attempts to extract the trailing endpoint slug from a full Service Broker service URI (<c>//prefix/services/{slug}</c>).
    /// </summary>
    public static bool TryExtractEndpointSlugFromServiceUri(
        string? targetServiceOrEndpoint,
        [NotNullWhen(true)] out string? slug)
    {
        if (!string.IsNullOrWhiteSpace(targetServiceOrEndpoint))
        {
            int servicesMarker = targetServiceOrEndpoint.LastIndexOf(ServicesPathSegment, StringComparison.OrdinalIgnoreCase);
            if (servicesMarker >= 0)
            {
                string candidate = targetServiceOrEndpoint[(servicesMarker + ServicesPathSegment.Length)..];
                if (!string.IsNullOrWhiteSpace(candidate))
                {
                    slug = candidate;
                    return true;
                }
            }
        }

        slug = null;
        return false;
    }
}
