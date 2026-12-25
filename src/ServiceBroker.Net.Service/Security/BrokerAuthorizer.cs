using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Enforces <see cref="IEndpointAclEvaluator"/> decisions, emitting structured audit logs (<c>EventId 6005</c>)
/// and bounded-cardinality authorization denial metrics while throwing generic client-safe exceptions.
/// </summary>
internal sealed partial class BrokerAuthorizer(
    IEndpointAclEvaluator aclEvaluator,
    ILogger<BrokerAuthorizer> logger) : IBrokerAuthorizer
{
    internal const string GenericDeniedMessage = "Permission denied for requested broker operation.";

    private readonly IEndpointAclEvaluator _aclEvaluator = aclEvaluator ?? throw new ArgumentNullException(nameof(aclEvaluator));
    private readonly ILogger<BrokerAuthorizer> _logger = logger ?? throw new ArgumentNullException(nameof(logger));

    public void Authorize(BrokerPrincipal principal, BrokerAclOperation operation, string? target)
    {
        ArgumentNullException.ThrowIfNull(principal);

        AclEvaluationResult result = _aclEvaluator.Evaluate(principal, operation, target);
        if (result.IsAllowed)
        {
            return;
        }

        string operationName = operation.ToString();
        LogAuthorizationDenied(
            _logger,
            principal.PrincipalId,
            principal.AuthenticationScheme,
            operationName,
            target ?? "(none)");

        ServiceBrokerMetrics.RecordAuthorizationDenied(operationName, principal.AuthenticationScheme);
        throw new BrokerAuthorizationException(GenericDeniedMessage);
    }

    public void AuthorizeAllMessageTypes(
        BrokerPrincipal principal,
        BrokerAclOperation operation,
        IReadOnlyList<string> messageTypes)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(messageTypes);

        if (messageTypes.Count == 0)
        {
            Authorize(principal, operation, target: null);
            return;
        }

        for (int i = 0; i < messageTypes.Count; i++)
        {
            Authorize(principal, operation, messageTypes[i]);
        }
    }

    public void AuthorizeFaultPublish(
        BrokerPrincipal principal,
        string endpointName,
        IReadOnlyList<string> faultMessageTypes)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(faultMessageTypes);

        AclEvaluationResult result = _aclEvaluator.EvaluateFaultPublish(principal, endpointName, faultMessageTypes);
        if (result.IsAllowed)
        {
            return;
        }

        string operationName = nameof(BrokerAclOperation.Publish);
        LogAuthorizationDenied(
            _logger,
            principal.PrincipalId,
            principal.AuthenticationScheme,
            operationName,
            endpointName);

        ServiceBrokerMetrics.RecordAuthorizationDenied(operationName, principal.AuthenticationScheme);
        throw new BrokerAuthorizationException(GenericDeniedMessage);
    }

    public bool HasAnyAllowRule(BrokerPrincipal principal, BrokerAclOperation operation)
    {
        ArgumentNullException.ThrowIfNull(principal);
        return _aclEvaluator.HasAnyAllowRule(principal, operation);
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.GrpcAuthorizationDenied,
        EventName = "GrpcAuthorizationDenied",
        Level = LogLevel.Warning,
        Message = "gRPC authorization denied for principal '{PrincipalId}' (scheme '{AuthenticationScheme}') on operation '{Operation}' targeting '{Target}'.")]
    private static partial void LogAuthorizationDenied(
        ILogger logger,
        string principalId,
        string authenticationScheme,
        string operation,
        string target);
}
