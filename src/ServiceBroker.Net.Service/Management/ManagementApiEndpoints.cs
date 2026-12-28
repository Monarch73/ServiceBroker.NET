using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Security;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// ASP.NET Core Minimal API endpoint registration for <c>ServiceBroker.Net.Service</c>'s
/// Management &amp; Diagnostics OpenAPI REST API (<c>/api/v1/...</c>, <c>FR-049</c>, <c>ADR-012</c>)
/// protected by opt-in authentication and hierarchical RBAC policies.
/// </summary>
public static class ManagementApiEndpoints
{
    private const string ApiRoutePrefix = "/api/v1";
    private const string ApiTag = "ServiceBroker Management";

    /// <summary>
    /// Maps all versioned Management &amp; Diagnostics REST endpoints under <c>/api/v1</c>.
    /// </summary>
    public static IEndpointRouteBuilder MapServiceBrokerManagementApi(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);

        RouteGroupBuilder group = endpoints.MapGroup(ApiRoutePrefix)
            .WithTags(ApiTag)
            .AddEndpointFilter<ManagementAuditEndpointFilter>()
            .AddEndpointFilter(new ManagementApiExceptionFilter())
            .AddEndpointFilter<ManagementCsrfProtectionFilter>();

        group.MapManagementAuthEndpoints();
        MapDiagnosticsAndTopologyEndpoints(group);
        MapDeadLetterEndpoints(group);
        MapScheduledMessageEndpoints(group);
        MapRecurringScheduleEndpoints(group);
        MapSubscriptionEndpoints(group);
        MapAdminEndpoints(group);

        return endpoints;
    }

    private static void MapDiagnosticsAndTopologyEndpoints(RouteGroupBuilder group)
    {
        group.MapGet("/diagnostics/overview", GetOverviewAsync)
            .WithName("GetPipelineOverview")
            .RequireAuthorization(ManagementAuthorizationPolicies.Viewer)
            .WithMetadata(new ManagementEndpointErrorMetadata("Diagnostics query failed", CatchAllNonFatalAsServiceUnavailable: true))
            .Produces<PipelineOverviewDto>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status401Unauthorized)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        group.MapGet("/topology/script", GetTopologyScript)
            .WithName("GetTopologyScript")
            .RequireAuthorization(ManagementAuthorizationPolicies.Viewer)
            .WithMetadata(new ManagementEndpointErrorMetadata("Topology script generation failed"))
            .Produces<TopologyScriptResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status401Unauthorized)
            .ProducesProblem(StatusCodes.Status403Forbidden);

        group.MapPost("/topology/validate", ValidateTopologyAsync)
            .WithName("ValidateTopology")
            .RequireAuthorization(ManagementAuthorizationPolicies.Operator)
            .WithMetadata(new ManagementEndpointErrorMetadata("Topology validation failed"))
            .Produces<TopologyValidationReport>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status401Unauthorized)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);
    }

    private static void MapDeadLetterEndpoints(RouteGroupBuilder group)
    {
        group.MapGet("/endpoints/{name}/dlq", PeekEndpointDlqAsync)
            .WithName("PeekEndpointDlq")
            .RequireAuthorization(ManagementAuthorizationPolicies.Viewer)
            .WithMetadata(new ManagementEndpointErrorMetadata("DLQ peek failed"))
            .Produces<DeadLetterPeekResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status401Unauthorized)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        group.MapPost("/endpoints/{name}/dlq/replay", ReplayEndpointDlqAsync)
            .WithName("ReplayEndpointDlq")
            .RequireAuthorization(ManagementAuthorizationPolicies.Operator)
            .WithMetadata(new ManagementEndpointErrorMetadata("DLQ replay failed"))
            .Produces<DeadLetterReplayResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status401Unauthorized)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        group.MapDelete("/endpoints/{name}/dlq", PurgeEndpointDlqAsync)
            .WithName("PurgeEndpointDlq")
            .RequireAuthorization(ManagementAuthorizationPolicies.Operator)
            .WithMetadata(new ManagementEndpointErrorMetadata("DLQ purge failed"))
            .Produces<DeadLetterPurgeResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status401Unauthorized)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);
    }

    private static void MapScheduledMessageEndpoints(RouteGroupBuilder group)
    {
        group.MapGet("/scheduled", ListScheduledMessagesAsync)
            .WithName("ListScheduledMessages")
            .RequireAuthorization(ManagementAuthorizationPolicies.Viewer)
            .WithMetadata(new ManagementEndpointErrorMetadata("Scheduled message listing failed"))
            .Produces<ScheduledMessagesResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status401Unauthorized)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        group.MapDelete("/scheduled/{tokenId}", CancelScheduledMessageAsync)
            .WithName("CancelScheduledMessage")
            .RequireAuthorization(ManagementAuthorizationPolicies.Operator)
            .WithMetadata(new ManagementEndpointErrorMetadata("Scheduled message cancellation failed"))
            .Produces<CancelScheduledMessageResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status401Unauthorized)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);
    }

    private static void MapRecurringScheduleEndpoints(RouteGroupBuilder group)
    {
        group.MapGet("/recurring", ListRecurringSchedulesAsync)
            .WithName("ListRecurringSchedules")
            .RequireAuthorization(ManagementAuthorizationPolicies.Viewer)
            .WithMetadata(new ManagementEndpointErrorMetadata("Recurring schedule listing failed"))
            .Produces<RecurringSchedulesResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status401Unauthorized)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        group.MapPost("/recurring", CreateManualRecurringScheduleAsync)
            .WithName("CreateManualRecurringSchedule")
            .RequireAuthorization(ManagementAuthorizationPolicies.Operator)
            .WithMetadata(new ManagementEndpointErrorMetadata("Recurring schedule creation failed"))
            .Produces<RecurringScheduleDto>(StatusCodes.Status201Created)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status401Unauthorized)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status409Conflict)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        group.MapPut("/recurring/{key}", UpdateManualRecurringScheduleAsync)
            .WithName("UpdateManualRecurringSchedule")
            .RequireAuthorization(ManagementAuthorizationPolicies.Operator)
            .WithMetadata(new ManagementEndpointErrorMetadata("Recurring schedule update failed"))
            .Produces<RecurringScheduleDto>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status401Unauthorized)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        group.MapPost("/recurring/{key}/pause", PauseRecurringScheduleAsync)
            .WithName("PauseRecurringSchedule")
            .RequireAuthorization(ManagementAuthorizationPolicies.Operator)
            .WithMetadata(new ManagementEndpointErrorMetadata("Recurring schedule pause failed"))
            .Produces<RecurringScheduleActionResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status401Unauthorized)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        group.MapPost("/recurring/{key}/resume", ResumeRecurringScheduleAsync)
            .WithName("ResumeRecurringSchedule")
            .RequireAuthorization(ManagementAuthorizationPolicies.Operator)
            .WithMetadata(new ManagementEndpointErrorMetadata("Recurring schedule resume failed"))
            .Produces<RecurringScheduleActionResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status401Unauthorized)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        group.MapPost("/recurring/{key}/trigger", TriggerRecurringScheduleAsync)
            .WithName("TriggerRecurringSchedule")
            .RequireAuthorization(ManagementAuthorizationPolicies.Operator)
            .WithMetadata(new ManagementEndpointErrorMetadata("Recurring schedule trigger failed"))
            .Produces<TriggerRecurringScheduleResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status401Unauthorized)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        group.MapDelete("/recurring/{key}", DeleteRecurringScheduleAsync)
            .WithName("DeleteRecurringSchedule")
            .RequireAuthorization(ManagementAuthorizationPolicies.Operator)
            .WithMetadata(new ManagementEndpointErrorMetadata("Recurring schedule deletion failed"))
            .Produces<DeleteRecurringScheduleResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status401Unauthorized)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);
    }

    private static void MapSubscriptionEndpoints(RouteGroupBuilder group)
    {
        group.MapGet("/subscriptions", ListSubscriptionsAsync)
            .WithName("ListSubscriptions")
            .RequireAuthorization(ManagementAuthorizationPolicies.Viewer)
            .WithMetadata(new ManagementEndpointErrorMetadata("Subscription listing failed"))
            .Produces<IReadOnlyList<SubscriptionDto>>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status401Unauthorized)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        group.MapDelete("/subscriptions", DeleteSubscriptionAsync)
            .WithName("DeleteSubscription")
            .RequireAuthorization(ManagementAuthorizationPolicies.Operator)
            .WithMetadata(new ManagementEndpointErrorMetadata("Subscription deletion failed"))
            .Produces(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status401Unauthorized)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);
    }

    private static void MapAdminEndpoints(RouteGroupBuilder group)
    {
        group.MapPost("/admin/cleanup-dialogs", CleanupOrphanedDialogsAsync)
            .WithName("CleanupOrphanedDialogs")
            .RequireAuthorization(ManagementAuthorizationPolicies.Admin)
            .WithMetadata(new ManagementEndpointErrorMetadata("Administrative dialog cleanup failed"))
            .Produces<CleanupDialogsResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status401Unauthorized)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);
    }

    private static async Task<IResult> GetOverviewAsync(
        HttpContext httpContext,
        [FromServices] PipelineDiagnosticsService diagnostics,
        [FromServices] IOptions<BrokerSecurityOptions> securityOptions,
        [FromServices] BrokerPrincipalResolver principalResolver,
        [FromServices] ManagementRoleEvaluator roleEvaluator,
        CancellationToken ct)
    {
        bool payloadInspectionAuthorized = IsPayloadInspectionAuthorized(
            httpContext,
            securityOptions,
            principalResolver,
            roleEvaluator);
        PipelineOverviewDto overview = await diagnostics
            .GetOverviewAsync(payloadInspectionAuthorized, ct)
            .ConfigureAwait(false);
        return Results.Ok(overview);
    }

    private static IResult GetTopologyScript(
        [FromQuery] string? grantRole,
        [FromQuery] string? sqlProducerRole,
        [FromServices] TopologyManagementService topology)
    {
        TopologyScriptResponse response = topology.GenerateTopologyScript(grantRole, sqlProducerRole);
        return Results.Ok(response);
    }

    private static async Task<IResult> ValidateTopologyAsync(
        [FromServices] TopologyManagementService topology,
        CancellationToken ct)
    {
        TopologyValidationReport report = await topology.ValidateTopologyAsync(ct).ConfigureAwait(false);
        return Results.Ok(report);
    }

    private static async Task<IResult> PeekEndpointDlqAsync(
        string name,
        [FromQuery] int? maxCount,
        [FromQuery] string? messageType,
        [FromQuery] DeadLetterReason? reason,
        [FromQuery] DateTimeOffset? olderThanUtc,
        [FromQuery] DateTimeOffset? newerThanUtc,
        [FromQuery] string? originalEndpoint,
        HttpContext httpContext,
        [FromServices] DeadLetterManagementService deadLetters,
        [FromServices] IOptions<BrokerSecurityOptions> securityOptions,
        [FromServices] BrokerPrincipalResolver principalResolver,
        [FromServices] ManagementRoleEvaluator roleEvaluator,
        CancellationToken ct)
    {
        bool payloadInspectionAuthorized = IsPayloadInspectionAuthorized(
            httpContext,
            securityOptions,
            principalResolver,
            roleEvaluator);
        var query = new DeadLetterPeekQuery(messageType, reason, olderThanUtc, newerThanUtc, originalEndpoint);
        DeadLetterPeekResponse result = await deadLetters
            .PeekDeadLettersAsync(name, maxCount, payloadInspectionAuthorized, query, ct)
            .ConfigureAwait(false);
        return Results.Ok(result);
    }

    private static async Task<IResult> ReplayEndpointDlqAsync(
        string name,
        [FromBody] DeadLetterReplayRequest? request,
        [FromServices] DeadLetterManagementService deadLetters,
        CancellationToken ct)
    {
        DeadLetterReplayResponse result = await deadLetters
            .ReplayDeadLettersAsync(name, request, ct)
            .ConfigureAwait(false);
        return Results.Ok(result);
    }

    private static async Task<IResult> PurgeEndpointDlqAsync(
        string name,
        [FromBody] DeadLetterPurgeRequest? request,
        [FromServices] DeadLetterManagementService deadLetters,
        CancellationToken ct)
    {
        DeadLetterPurgeResponse result = await deadLetters
            .PurgeDeadLettersAsync(name, request, ct)
            .ConfigureAwait(false);
        return Results.Ok(result);
    }

    private static async Task<IResult> ListScheduledMessagesAsync(
        [FromQuery] int? maxCount,
        [FromQuery] string? status,
        HttpContext httpContext,
        [FromServices] ScheduledMessageManagementService scheduledMessages,
        [FromServices] IOptions<BrokerSecurityOptions> securityOptions,
        [FromServices] BrokerPrincipalResolver principalResolver,
        [FromServices] ManagementRoleEvaluator roleEvaluator,
        CancellationToken ct)
    {
        bool payloadInspectionAuthorized = IsPayloadInspectionAuthorized(
            httpContext,
            securityOptions,
            principalResolver,
            roleEvaluator);
        ScheduledMessagesResponse result = await scheduledMessages
            .ListScheduledMessagesAsync(maxCount, payloadInspectionAuthorized, status, ct)
            .ConfigureAwait(false);
        return Results.Ok(result);
    }

    private static async Task<IResult> CancelScheduledMessageAsync(
        string tokenId,
        [FromServices] ScheduledMessageManagementService scheduledMessages,
        CancellationToken ct)
    {
        CancelScheduledMessageResponse result = await scheduledMessages
            .CancelScheduledMessageAsync(tokenId, ct)
            .ConfigureAwait(false);
        return result.Cancelled
            ? Results.Ok(result)
            : Results.Problem(
                title: "Scheduled message not found",
                detail: $"No pending or failed scheduled message matching token '{result.TokenId}' was found.",
                statusCode: StatusCodes.Status404NotFound,
                extensions: new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["tokenId"] = result.TokenId,
                    ["cancelled"] = false,
                });
    }

    private static async Task<IResult> ListRecurringSchedulesAsync(
        [FromQuery] int? maxCount,
        HttpContext httpContext,
        [FromServices] RecurringScheduleManagementService recurringSchedules,
        [FromServices] IOptions<BrokerSecurityOptions> securityOptions,
        [FromServices] BrokerPrincipalResolver principalResolver,
        [FromServices] ManagementRoleEvaluator roleEvaluator,
        CancellationToken ct)
    {
        bool payloadInspectionAuthorized = IsPayloadInspectionAuthorized(
            httpContext,
            securityOptions,
            principalResolver,
            roleEvaluator);
        RecurringSchedulesResponse result = await recurringSchedules
            .ListRecurringSchedulesAsync(maxCount, payloadInspectionAuthorized, ct)
            .ConfigureAwait(false);
        return Results.Ok(result);
    }

    private static async Task<IResult> CreateManualRecurringScheduleAsync(
        [FromBody] CreateManualRecurringScheduleRequest request,
        HttpContext httpContext,
        [FromServices] RecurringScheduleManagementService recurringSchedules,
        [FromServices] IOptions<BrokerSecurityOptions> securityOptions,
        [FromServices] BrokerPrincipalResolver principalResolver,
        [FromServices] ManagementRoleEvaluator roleEvaluator,
        CancellationToken ct)
    {
        bool payloadInspectionAuthorized = IsPayloadInspectionAuthorized(
            httpContext,
            securityOptions,
            principalResolver,
            roleEvaluator);
        RecurringScheduleDto created = await recurringSchedules
            .CreateManualRecurringScheduleAsync(request, payloadInspectionAuthorized, ct)
            .ConfigureAwait(false);
        return Results.Created($"/api/v1/recurring/{Uri.EscapeDataString(created.ScheduleKey)}", created);
    }

    private static async Task<IResult> UpdateManualRecurringScheduleAsync(
        string key,
        [FromBody] UpdateManualRecurringScheduleRequest request,
        HttpContext httpContext,
        [FromServices] RecurringScheduleManagementService recurringSchedules,
        [FromServices] IOptions<BrokerSecurityOptions> securityOptions,
        [FromServices] BrokerPrincipalResolver principalResolver,
        [FromServices] ManagementRoleEvaluator roleEvaluator,
        CancellationToken ct)
    {
        bool payloadInspectionAuthorized = IsPayloadInspectionAuthorized(
            httpContext,
            securityOptions,
            principalResolver,
            roleEvaluator);
        RecurringScheduleDto? updated = await recurringSchedules
            .UpdateManualRecurringScheduleAsync(key, request, payloadInspectionAuthorized, ct)
            .ConfigureAwait(false);
        return updated is not null
            ? Results.Ok(updated)
            : Results.Problem(
                title: "Recurring schedule not found",
                detail: $"No recurring schedule matching key '{key}' was found.",
                statusCode: StatusCodes.Status404NotFound);
    }

    private static async Task<IResult> PauseRecurringScheduleAsync(
        string key,
        [FromServices] RecurringScheduleManagementService recurringSchedules,
        CancellationToken ct)
    {
        RecurringScheduleActionOutcome outcome = await recurringSchedules
            .PauseRecurringScheduleAsync(key, ct)
            .ConfigureAwait(false);
        return outcome.Found
            ? Results.Ok(new RecurringScheduleActionResponse(
                outcome.ScheduleKey,
                outcome.IsPaused,
                outcome.NextFireTimeUtc,
                outcome.Changed))
            : Results.Problem(
                title: "Recurring schedule not found",
                detail: $"No recurring schedule matching key '{outcome.ScheduleKey}' was found.",
                statusCode: StatusCodes.Status404NotFound);
    }

    private static async Task<IResult> ResumeRecurringScheduleAsync(
        string key,
        [FromServices] RecurringScheduleManagementService recurringSchedules,
        CancellationToken ct)
    {
        RecurringScheduleActionOutcome outcome = await recurringSchedules
            .ResumeRecurringScheduleAsync(key, ct)
            .ConfigureAwait(false);
        return outcome.Found
            ? Results.Ok(new RecurringScheduleActionResponse(
                outcome.ScheduleKey,
                outcome.IsPaused,
                outcome.NextFireTimeUtc,
                outcome.Changed))
            : Results.Problem(
                title: "Recurring schedule not found",
                detail: $"No recurring schedule matching key '{outcome.ScheduleKey}' was found.",
                statusCode: StatusCodes.Status404NotFound);
    }

    private static async Task<IResult> TriggerRecurringScheduleAsync(
        string key,
        [FromServices] RecurringScheduleManagementService recurringSchedules,
        CancellationToken ct)
    {
        RecurringScheduleTriggerOutcome outcome = await recurringSchedules
            .TriggerRecurringScheduleAsync(key, ct)
            .ConfigureAwait(false);
        return outcome.Found
            ? Results.Ok(new TriggerRecurringScheduleResponse(
                outcome.ScheduleKey,
                outcome.MessageId!.Value,
                outcome.TriggeredAtUtc!.Value))
            : Results.Problem(
                title: "Recurring schedule not found",
                detail: $"No recurring schedule matching key '{outcome.ScheduleKey}' was found.",
                statusCode: StatusCodes.Status404NotFound);
    }

    private static async Task<IResult> DeleteRecurringScheduleAsync(
        string key,
        [FromServices] RecurringScheduleManagementService recurringSchedules,
        CancellationToken ct)
    {
        bool deleted = await recurringSchedules
            .DeleteRecurringScheduleAsync(key, ct)
            .ConfigureAwait(false);
        return deleted
            ? Results.Ok(new DeleteRecurringScheduleResponse(key, Deleted: true))
            : Results.Problem(
                title: "Recurring schedule not found",
                detail: $"No recurring schedule matching key '{key}' was found.",
                statusCode: StatusCodes.Status404NotFound,
                extensions: new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["scheduleKey"] = key,
                    ["deleted"] = false,
                });
    }

    private static async Task<IResult> ListSubscriptionsAsync(
        [FromServices] SubscriptionManagementService subscriptions,
        CancellationToken ct)
    {
        IReadOnlyList<SubscriptionDto> items = await subscriptions.ListSubscriptionsAsync(ct).ConfigureAwait(false);
        return Results.Ok(items);
    }

    private static async Task<IResult> DeleteSubscriptionAsync(
        [FromBody] DeleteSubscriptionRequest request,
        [FromServices] SubscriptionManagementService subscriptions,
        CancellationToken ct)
    {
        bool deleted = await subscriptions.DeleteSubscriptionAsync(request, ct).ConfigureAwait(false);
        return deleted
            ? Results.Ok(new { deleted = true })
            : Results.Problem(
                title: "Subscription not found",
                detail: request.BindingKey is null
                    ? $"No subscription matching message type '{request.MessageType}' and subscriber '{request.SubscriberService}' was found."
                    : $"No subscription matching message type '{request.MessageType}', subscriber '{request.SubscriberService}', and binding key '{request.BindingKey}' was found.",
                statusCode: StatusCodes.Status404NotFound,
                extensions: new Dictionary<string, object?>(StringComparer.Ordinal) { ["deleted"] = false });
    }

    private static async Task<IResult> CleanupOrphanedDialogsAsync(
        [FromBody] CleanupDialogsRequest? request,
        [FromServices] DialogMaintenanceService dialogMaintenance,
        CancellationToken ct)
    {
        CleanupDialogsResponse result = await dialogMaintenance
            .CleanupOrphanedDialogsAsync(request, ct)
            .ConfigureAwait(false);
        return Results.Ok(result);
    }

    private static bool IsPayloadInspectionAuthorized(
        HttpContext httpContext,
        IOptions<BrokerSecurityOptions> securityOptions,
        BrokerPrincipalResolver principalResolver,
        ManagementRoleEvaluator roleEvaluator)
    {
        ManagementAuthMode mode = securityOptions.Value.Management.Mode;
        if (mode == ManagementAuthMode.Anonymous)
        {
            return true;
        }

        BrokerPrincipal principal = principalResolver.ResolveForManagement(
            httpContext.User,
            BrokerSecuritySchemes.ResolveManagementScheme(mode));
        return roleEvaluator.HasPayloadReader(principal);
    }
}
