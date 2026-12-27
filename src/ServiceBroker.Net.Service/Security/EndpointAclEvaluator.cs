using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Default deny-by-default ACL evaluator supporting additive principal and role rule unions
/// and linear-time wildcard matching.
/// </summary>
internal sealed class EndpointAclEvaluator(IOptions<BrokerSecurityOptions> options) : IEndpointAclEvaluator
{
    private const string WildcardPrincipal = "*";

    private readonly IOptions<BrokerSecurityOptions> _options = options ?? throw new ArgumentNullException(nameof(options));

    public AclEvaluationResult Evaluate(BrokerPrincipal principal, BrokerAclOperation operation, string? target)
    {
        ArgumentNullException.ThrowIfNull(principal);

        GrpcSecurityOptions grpcOptions = _options.Value.Grpc;
        if (grpcOptions.Mode == GrpcAuthMode.None)
        {
            return new AclEvaluationResult(true, "AnonymousMode");
        }

        if (!principal.IsAuthenticated)
        {
            return new AclEvaluationResult(false, "Unauthenticated");
        }

        if (operation == BrokerAclOperation.CancelSchedule)
        {
            return EvaluateCancelSchedule(grpcOptions.Policies, principal);
        }

        if (string.IsNullOrWhiteSpace(target))
        {
            return new AclEvaluationResult(false, "MissingTarget");
        }

        for (int i = 0; i < grpcOptions.Policies.Count; i++)
        {
            EndpointAclRule rule = grpcOptions.Policies[i];
            if (!RuleMatchesPrincipal(rule, principal))
            {
                continue;
            }

            if (RuleAllowsTarget(rule, operation, target, grpcOptions.ImplicitRegisterEndpointForConsumers))
            {
                return new AclEvaluationResult(true, "MatchedAllowRule");
            }
        }

        return new AclEvaluationResult(false, "DeniedByDefault");
    }

    public AclEvaluationResult EvaluateFaultPublish(
        BrokerPrincipal principal,
        string endpointName,
        IReadOnlyList<string> faultMessageTypes)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(faultMessageTypes);

        GrpcSecurityOptions grpcOptions = _options.Value.Grpc;
        if (grpcOptions.Mode == GrpcAuthMode.None)
        {
            return new AclEvaluationResult(true, "AnonymousMode");
        }

        if (!principal.IsAuthenticated)
        {
            return new AclEvaluationResult(false, "Unauthenticated");
        }

        if (grpcOptions.ImplicitFaultPublishForConsumers)
        {
            return Evaluate(principal, BrokerAclOperation.Consume, endpointName);
        }

        if (faultMessageTypes.Count == 0)
        {
            return new AclEvaluationResult(false, "MissingTarget");
        }

        for (int i = 0; i < faultMessageTypes.Count; i++)
        {
            AclEvaluationResult publishResult = Evaluate(principal, BrokerAclOperation.Publish, faultMessageTypes[i]);
            if (!publishResult.IsAllowed)
            {
                return publishResult;
            }
        }

        return new AclEvaluationResult(true, "MatchedAllowRule");
    }

    public bool HasAnyAllowRule(BrokerPrincipal principal, BrokerAclOperation operation)
    {
        ArgumentNullException.ThrowIfNull(principal);

        GrpcSecurityOptions grpcOptions = _options.Value.Grpc;
        if (grpcOptions.Mode == GrpcAuthMode.None)
        {
            return true;
        }

        if (!principal.IsAuthenticated)
        {
            return false;
        }

        for (int i = 0; i < grpcOptions.Policies.Count; i++)
        {
            EndpointAclRule rule = grpcOptions.Policies[i];
            if (!RuleMatchesPrincipal(rule, principal))
            {
                continue;
            }

            if (RuleHasAnyGrant(rule, operation, grpcOptions.ImplicitRegisterEndpointForConsumers))
            {
                return true;
            }
        }

        return false;
    }

    private static AclEvaluationResult EvaluateCancelSchedule(List<EndpointAclRule> policies, BrokerPrincipal principal)
    {
        for (int i = 0; i < policies.Count; i++)
        {
            EndpointAclRule rule = policies[i];
            if (RuleMatchesPrincipal(rule, principal) && rule.AllowCancelSchedule)
            {
                return new AclEvaluationResult(true, "MatchedAllowRule");
            }
        }

        return new AclEvaluationResult(false, "DeniedByDefault");
    }

    private static bool RuleMatchesPrincipal(EndpointAclRule rule, BrokerPrincipal principal)
    {
        if (!string.IsNullOrWhiteSpace(rule.Principal)
            && (string.Equals(rule.Principal, WildcardPrincipal, StringComparison.Ordinal)
                || string.Equals(rule.Principal, principal.PrincipalId, StringComparison.OrdinalIgnoreCase)))
        {
            return true;
        }

        if (!string.IsNullOrWhiteSpace(rule.Role) && ContainsRoleIgnoreCase(principal.Roles, rule.Role))
        {
            return true;
        }

        return false;
    }

    private static bool ContainsRoleIgnoreCase(IReadOnlySet<string> roles, string expectedRole)
    {
        if (roles.Count == 0)
        {
            return false;
        }

        if (roles is HashSet<string> hashSet && Equals(hashSet.Comparer, StringComparer.OrdinalIgnoreCase))
        {
            return hashSet.Contains(expectedRole);
        }

        foreach (string role in roles)
        {
            if (string.Equals(role, expectedRole, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static bool RuleAllowsTarget(
        EndpointAclRule rule,
        BrokerAclOperation operation,
        string target,
        bool implicitRegisterEndpointForConsumers) =>
        operation switch
        {
            BrokerAclOperation.Send => MatchesAny(rule.AllowSend, target, StringComparison.OrdinalIgnoreCase),
            BrokerAclOperation.Publish => MatchesAny(rule.AllowPublish, target, StringComparison.Ordinal),
            BrokerAclOperation.Consume => MatchesAny(rule.AllowConsume, target, StringComparison.OrdinalIgnoreCase),
            BrokerAclOperation.Request => MatchesAny(rule.AllowRequest, target, StringComparison.OrdinalIgnoreCase),
            BrokerAclOperation.RegisterEndpoint =>
                MatchesAny(rule.AllowRegisterEndpoint, target, StringComparison.OrdinalIgnoreCase)
                || (implicitRegisterEndpointForConsumers
                    && MatchesAny(rule.AllowConsume, target, StringComparison.OrdinalIgnoreCase)),
            BrokerAclOperation.ScheduleSend => MatchesAny(rule.AllowScheduleSend, target, StringComparison.OrdinalIgnoreCase),
            BrokerAclOperation.SchedulePublish => MatchesAny(rule.AllowSchedulePublish, target, StringComparison.Ordinal),
            BrokerAclOperation.CancelSchedule => rule.AllowCancelSchedule,
            BrokerAclOperation.ManageRecurringSchedule => MatchesAny(rule.AllowManageRecurringSchedules, target, StringComparison.OrdinalIgnoreCase),
            _ => false,
        };

    private static bool RuleHasAnyGrant(
        EndpointAclRule rule,
        BrokerAclOperation operation,
        bool implicitRegisterEndpointForConsumers) =>
        operation switch
        {
            BrokerAclOperation.Send => HasNonEmptyPattern(rule.AllowSend),
            BrokerAclOperation.Publish => HasNonEmptyPattern(rule.AllowPublish),
            BrokerAclOperation.Consume => HasNonEmptyPattern(rule.AllowConsume),
            BrokerAclOperation.Request => HasNonEmptyPattern(rule.AllowRequest),
            BrokerAclOperation.RegisterEndpoint =>
                HasNonEmptyPattern(rule.AllowRegisterEndpoint)
                || (implicitRegisterEndpointForConsumers && HasNonEmptyPattern(rule.AllowConsume)),
            BrokerAclOperation.ScheduleSend => HasNonEmptyPattern(rule.AllowScheduleSend),
            BrokerAclOperation.SchedulePublish => HasNonEmptyPattern(rule.AllowSchedulePublish),
            BrokerAclOperation.CancelSchedule => rule.AllowCancelSchedule,
            BrokerAclOperation.ManageRecurringSchedule => HasNonEmptyPattern(rule.AllowManageRecurringSchedules),
            _ => false,
        };

    private static bool MatchesAny(List<string> patterns, string target, StringComparison comparison)
    {
        ReadOnlySpan<char> targetSpan = target.AsSpan();
        for (int i = 0; i < patterns.Count; i++)
        {
            string pattern = patterns[i];
            if (!string.IsNullOrWhiteSpace(pattern)
                && GlobPatternMatcher.IsMatch(pattern.AsSpan(), targetSpan, comparison))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasNonEmptyPattern(List<string> patterns)
    {
        for (int i = 0; i < patterns.Count; i++)
        {
            if (!string.IsNullOrWhiteSpace(patterns[i]))
            {
                return true;
            }
        }

        return false;
    }
}
