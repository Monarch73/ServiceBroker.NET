namespace ServiceBroker.Net;

/// <summary>
/// Assigns an explicit, CLR-independent logical URN message type identifier to a message contract (<c>FR-001</c>, <c>FR-002</c>).
/// </summary>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Interface, Inherited = false, AllowMultiple = false)]
public sealed class MessageTypeAttribute : Attribute
{
    private readonly string? _explicitUrn;
    private readonly string? _namespace;
    private readonly string? _name;
    private int _version = 1;

    /// <summary>
    /// Initializes a new instance of the <see cref="MessageTypeAttribute"/> class with an explicit URN.
    /// </summary>
    /// <param name="urn">The logical URN identifier (for example, <c>urn:message:orders:order-submitted:v1</c>).</param>
    public MessageTypeAttribute(string urn)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(urn);
        _explicitUrn = urn;
        if (Protocol.DefaultMessageTypeNameFormatter.TryParseVersionFromUrn(urn, out int parsedVersion))
        {
            _version = parsedVersion;
        }
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="MessageTypeAttribute"/> class from namespace, name, and version segments.
    /// </summary>
    /// <param name="namespace">The logical namespace slug (for example, <c>orders</c>).</param>
    /// <param name="name">The logical message name slug (for example, <c>order-submitted</c>).</param>
    /// <param name="version">The positive integer schema version (default <c>1</c>).</param>
    public MessageTypeAttribute(string @namespace, string name, int version = 1)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(@namespace);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentOutOfRangeException.ThrowIfLessThan(version, 1);

        _namespace = @namespace;
        _name = name;
        _version = version;
    }

    /// <summary>
    /// Gets the logical URN message type identifier.
    /// </summary>
    public string Urn => _explicitUrn ?? $"urn:message:{_namespace}:{_name}:v{_version}";

    /// <summary>
    /// Gets the integer schema version associated with this contract.
    /// </summary>
    public int Version
    {
        get => _version;
        init
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, 1);
            _version = value;
        }
    }
}

/// <summary>
/// Reserved system and W3C tracing header keys defined by <c>SPEC-05</c> Section 4.
/// </summary>
public static class ServiceBrokerHeaders
{
    /// <summary>W3C Trace Context parent span header.</summary>
    public const string TraceParent = "traceparent";

    /// <summary>W3C Trace Context vendor state header.</summary>
    public const string TraceState = "tracestate";

    /// <summary>Partition key used for deterministic dialog-slot FIFO ordering.</summary>
    public const string PartitionKey = "sb-partition-key";

    /// <summary>Integer count of delayed redeliveries attempted.</summary>
    public const string RedeliveryCount = "sb-redelivery-count";

    /// <summary>Original receive endpoint name before dead-letter routing.</summary>
    public const string OriginalEndpoint = "sb-original-endpoint";

    /// <summary>Original message identifier preserved across DLQ and replay.</summary>
    public const string OriginalMessageId = "sb-original-message-id";

    /// <summary>ISO-8601 UTC timestamp recorded when a DLQ message is replayed.</summary>
    public const string ReplayedAt = "sb-replayed-at";

    /// <summary>Exception type name recorded on terminal fault or DLQ.</summary>
    public const string FaultExceptionType = "sb-fault-exception-type";

    /// <summary>Sanitized exception message (max 2048 chars).</summary>
    public const string FaultMessage = "sb-fault-message";

    /// <summary>Optional exception stack trace (omitted by default in production).</summary>
    public const string FaultStackTrace = "sb-fault-stacktrace";

    /// <summary>ISO-8601 UTC timestamp of terminal failure.</summary>
    public const string FaultTimestamp = "sb-fault-timestamp";

    /// <summary>Machine or container name that faulted the message.</summary>
    public const string FaultHost = "sb-fault-host";

    /// <summary>Total immediate + delayed retry attempts executed.</summary>
    public const string RetryCount = "sb-retry-count";

    /// <summary>Optional message kind hint: <c>command</c>, <c>event</c>, <c>request</c>, <c>response</c>, or <c>fault</c>.</summary>
    public const string MessageKind = "sb-message-kind";
}
