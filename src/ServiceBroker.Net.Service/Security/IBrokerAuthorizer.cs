namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Enforces broker ACL policies by throwing <see cref="ServiceBroker.Net.Exceptions.BrokerAuthorizationException"/>
/// with a generic message on denial and recording audit logs and metrics.
/// </summary>
internal interface IBrokerAuthorizer
{
    /// <summary>
    /// Authorizes <paramref name="principal"/> to execute <paramref name="operation"/> on <paramref name="target"/>.
    /// </summary>
    void Authorize(BrokerPrincipal principal, BrokerAclOperation operation, string? target);

    /// <summary>
    /// Authorizes <paramref name="principal"/> against every message type URN in <paramref name="messageTypes"/>
    /// (preventing polymorphic publish piggybacking).
    /// </summary>
    void AuthorizeAllMessageTypes(
        BrokerPrincipal principal,
        BrokerAclOperation operation,
        IReadOnlyList<string> messageTypes);

    /// <summary>
    /// Authorizes <paramref name="principal"/> to publish validated <c>Fault&lt;T&gt;</c> events originating from
    /// a dead-lettered delivery on <paramref name="endpointName"/>.
    /// </summary>
    void AuthorizeFaultPublish(
        BrokerPrincipal principal,
        string endpointName,
        IReadOnlyList<string> faultMessageTypes);

    /// <summary>
    /// Returns <see langword="true"/> when <paramref name="principal"/> has at least one matching allow rule
    /// for <paramref name="operation"/>.
    /// </summary>
    bool HasAnyAllowRule(BrokerPrincipal principal, BrokerAclOperation operation);
}
