using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Security;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Endpoint filter emitting structured audit logs (<c>EventId 6106</c>) for all mutating Management API
/// operations without ever recording message payloads, headers, or authentication secrets.
/// </summary>
internal sealed partial class ManagementAuditEndpointFilter(
    IOptions<BrokerSecurityOptions> securityOptions,
    BrokerPrincipalResolver principalResolver,
    ILogger<ManagementAuditEndpointFilter> logger) : IEndpointFilter
{
    private const int MaxTargetLength = 128;

    private readonly IOptions<BrokerSecurityOptions> _securityOptions =
        securityOptions ?? throw new ArgumentNullException(nameof(securityOptions));
    private readonly BrokerPrincipalResolver _principalResolver =
        principalResolver ?? throw new ArgumentNullException(nameof(principalResolver));
    private readonly ILogger<ManagementAuditEndpointFilter> _logger =
        logger ?? throw new ArgumentNullException(nameof(logger));

    public async ValueTask<object?> InvokeAsync(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);

        HttpContext httpContext = context.HttpContext;
        if (!ManagementCsrfProtectionFilter.IsMutatingMethod(httpContext.Request.Method))
        {
            return await next(context).ConfigureAwait(false);
        }

        int outcomeStatusCode = StatusCodes.Status500InternalServerError;
        try
        {
            object? result = await next(context).ConfigureAwait(false);
            outcomeStatusCode = ResolveStatusCode(result, httpContext.Response.StatusCode);
            return result;
        }
        finally
        {
            ManagementAuthMode mode = _securityOptions.Value.Management.Mode;
            string? fallbackScheme = BrokerSecuritySchemes.ResolveManagementScheme(mode);
            BrokerPrincipal principal = _principalResolver.ResolveForManagement(httpContext.User, fallbackScheme);
            string action = ResolveActionName(httpContext);
            string target = ResolveSanitizedTarget(context);

            LogAuditOperation(
                _logger,
                principal.PrincipalId,
                principal.AuthenticationScheme,
                action,
                target,
                outcomeStatusCode);
        }
    }

    private static int ResolveStatusCode(object? result, int fallbackResponseStatus)
    {
        if (result is IStatusCodeHttpResult { StatusCode: int statusCode })
        {
            return statusCode;
        }

        return fallbackResponseStatus > 0 ? fallbackResponseStatus : StatusCodes.Status200OK;
    }

    private static string ResolveActionName(HttpContext httpContext)
    {
        Endpoint? endpoint = httpContext.GetEndpoint();
        IEndpointNameMetadata? nameMetadata = endpoint?.Metadata.GetMetadata<IEndpointNameMetadata>();
        if (!string.IsNullOrWhiteSpace(nameMetadata?.EndpointName))
        {
            return nameMetadata.EndpointName;
        }

        return $"{httpContext.Request.Method} {httpContext.Request.Path.Value ?? string.Empty}";
    }

    private static string ResolveSanitizedTarget(EndpointFilterInvocationContext context)
    {
        RouteValueDictionary routeValues = context.HttpContext.Request.RouteValues;
        if (routeValues.TryGetValue("name", out object? nameVal) && nameVal is string endpointName && !string.IsNullOrWhiteSpace(endpointName))
        {
            return SanitizeTarget(BuildEndpointTarget(endpointName, context.Arguments));
        }

        if (routeValues.TryGetValue("tokenId", out object? tokenVal) && tokenVal is string tokenId && !string.IsNullOrWhiteSpace(tokenId))
        {
            return SanitizeTarget($"token:{tokenId}");
        }

        if (routeValues.TryGetValue("key", out object? keyVal) && keyVal is string scheduleKey && !string.IsNullOrWhiteSpace(scheduleKey))
        {
            return SanitizeTarget($"recurring:{scheduleKey}");
        }

        for (int i = 0; i < context.Arguments.Count; i++)
        {
            switch (context.Arguments[i])
            {
                case DeleteSubscriptionRequest subReq:
                    return SanitizeTarget($"subscription:{subReq.MessageType}");
                case CreateManualRecurringScheduleRequest createReq:
                    return SanitizeTarget($"recurring:{createReq.ScheduleKey}");
            }
        }

        return "management";
    }

    private static string BuildEndpointTarget(string endpointName, IList<object?> arguments)
    {
        string target = $"endpoint:{endpointName}";

        for (int i = 0; i < arguments.Count; i++)
        {
            switch (arguments[i])
            {
                case DeadLetterReplayRequest replayRequest:
                    if (!string.IsNullOrWhiteSpace(replayRequest.TargetEndpoint))
                    {
                        target = $"{target}->target:{replayRequest.TargetEndpoint.Trim()}";
                    }

                    return HasReplayFilters(replayRequest) ? $"{target}[filtered]" : target;

                case DeadLetterPurgeRequest purgeRequest:
                    return HasPurgeFilters(purgeRequest) ? $"{target}[filtered]" : target;
            }
        }

        return target;
    }

    private static bool HasReplayFilters(DeadLetterReplayRequest request) =>
        request.MessageIds is { Count: > 0 }
        || !string.IsNullOrWhiteSpace(request.MessageType)
        || request.Reason.HasValue
        || request.OlderThanUtc.HasValue
        || request.NewerThanUtc.HasValue
        || !string.IsNullOrWhiteSpace(request.OriginalEndpoint);

    private static bool HasPurgeFilters(DeadLetterPurgeRequest request) =>
        request.MessageIds is { Count: > 0 }
        || request.QueueEntryKeys is { Count: > 0 }
        || !string.IsNullOrWhiteSpace(request.MessageType)
        || request.Reason.HasValue
        || request.OlderThanUtc.HasValue
        || request.NewerThanUtc.HasValue
        || !string.IsNullOrWhiteSpace(request.OriginalEndpoint);

    private static string SanitizeTarget(string rawTarget)
    {
        string scrubbed = SensitiveDataRedactor.ScrubSecrets(rawTarget)
            .Replace("\r", string.Empty, StringComparison.Ordinal)
            .Replace("\n", string.Empty, StringComparison.Ordinal);

        return scrubbed.Length <= MaxTargetLength ? scrubbed : scrubbed[..MaxTargetLength];
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ManagementAuditOperationExecuted,
        EventName = "ManagementAuditOperationExecuted",
        Level = LogLevel.Information,
        Message = "Management audit: principal='{PrincipalId}', scheme='{Scheme}', action='{Action}', target='{Target}', outcome={StatusCode}.")]
    private static partial void LogAuditOperation(
        ILogger logger,
        string principalId,
        string scheme,
        string action,
        string target,
        int statusCode);
}
