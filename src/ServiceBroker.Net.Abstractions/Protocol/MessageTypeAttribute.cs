namespace ServiceBroker.Net.Protocol;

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
        if (DefaultMessageTypeNameFormatter.TryParseVersionFromUrn(urn, out int parsedVersion))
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
