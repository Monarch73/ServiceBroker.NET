namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Evaluates gRPC operations and targets against configured per-endpoint and per-message-type ACL rules.
/// </summary>
internal interface IEndpointAclEvaluator
{
    /// <summary>
    /// Evaluates whether <paramref name="principal"/> is permitted to perform <paramref name="operation"/> on <paramref name="target"/>.
    /// </summary>
    AclEvaluationResult Evaluate(BrokerPrincipal principal, BrokerAclOperation operation, string? target);

    /// <summary>
    /// Evaluates whether <paramref name="principal"/> is permitted to publish validated <c>Fault&lt;T&gt;</c> events
    /// originating from a dead-lettered delivery on <paramref name="endpointName"/>.
    /// </summary>
    AclEvaluationResult EvaluateFaultPublish(
        BrokerPrincipal principal,
        string endpointName,
        IReadOnlyList<string> faultMessageTypes);

    /// <summary>
    /// Returns <see langword="true"/> when <paramref name="principal"/> has at least one matching allow rule
    /// for <paramref name="operation"/> (used for fast-deny before subscription probing).
    /// </summary>
    bool HasAnyAllowRule(BrokerPrincipal principal, BrokerAclOperation operation);
}
