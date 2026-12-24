using Microsoft.AspNetCore.Mvc;
using ServiceBroker.Net.Management;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// ASP.NET Core Minimal API endpoint registration for <c>ServiceBroker.Net.Service</c>'s
/// unauthenticated Management &amp; Diagnostics OpenAPI REST API (<c>/api/v1/...</c>, <c>FR-049</c>, <c>ADR-012</c>).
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
            .AddEndpointFilter(new ManagementApiExceptionFilter());

        MapDiagnosticsAndTopologyEndpoints(group);
        MapDeadLetterEndpoints(group);
        MapScheduledMessageEndpoints(group);
        MapSubscriptionEndpoints(group);
        MapAdminEndpoints(group);

        return endpoints;
    }

    private static void MapDiagnosticsAndTopologyEndpoints(RouteGroupBuilder group)
    {
        group.MapGet("/diagnostics/overview", GetOverviewAsync)
            .WithName("GetPipelineOverview")
            .WithMetadata(new ManagementEndpointErrorMetadata("Diagnostics query failed", CatchAllNonFatalAsServiceUnavailable: true))
            .Produces<PipelineOverviewDto>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        group.MapGet("/topology/script", GetTopologyScript)
            .WithName("GetTopologyScript")
            .WithMetadata(new ManagementEndpointErrorMetadata("Topology script generation failed"))
            .Produces<TopologyScriptResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest);

        group.MapPost("/topology/validate", ValidateTopologyAsync)
            .WithName("ValidateTopology")
            .WithMetadata(new ManagementEndpointErrorMetadata("Topology validation failed"))
            .Produces<TopologyValidationReport>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);
    }

    private static void MapDeadLetterEndpoints(RouteGroupBuilder group)
    {
        group.MapGet("/endpoints/{name}/dlq", PeekEndpointDlqAsync)
            .WithName("PeekEndpointDlq")
            .WithMetadata(new ManagementEndpointErrorMetadata("DLQ peek failed"))
            .Produces<DeadLetterPeekResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        group.MapPost("/endpoints/{name}/dlq/replay", ReplayEndpointDlqAsync)
            .WithName("ReplayEndpointDlq")
            .WithMetadata(new ManagementEndpointErrorMetadata("DLQ replay failed"))
            .Produces<DeadLetterReplayResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        group.MapDelete("/endpoints/{name}/dlq", PurgeEndpointDlqAsync)
            .WithName("PurgeEndpointDlq")
            .WithMetadata(new ManagementEndpointErrorMetadata("DLQ purge failed"))
            .Produces<DeadLetterPurgeResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);
    }

    private static void MapScheduledMessageEndpoints(RouteGroupBuilder group)
    {
        group.MapGet("/scheduled", ListScheduledMessagesAsync)
            .WithName("ListScheduledMessages")
            .WithMetadata(new ManagementEndpointErrorMetadata("Scheduled message listing failed"))
            .Produces<ScheduledMessagesResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        group.MapDelete("/scheduled/{tokenId}", CancelScheduledMessageAsync)
            .WithName("CancelScheduledMessage")
            .WithMetadata(new ManagementEndpointErrorMetadata("Scheduled message cancellation failed"))
            .Produces<CancelScheduledMessageResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);
    }

    private static void MapSubscriptionEndpoints(RouteGroupBuilder group)
    {
        group.MapGet("/subscriptions", ListSubscriptionsAsync)
            .WithName("ListSubscriptions")
            .WithMetadata(new ManagementEndpointErrorMetadata("Subscription listing failed"))
            .Produces<IReadOnlyList<SubscriptionDto>>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        group.MapDelete("/subscriptions", DeleteSubscriptionAsync)
            .WithName("DeleteSubscription")
            .WithMetadata(new ManagementEndpointErrorMetadata("Subscription deletion failed"))
            .Produces(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);
    }

    private static void MapAdminEndpoints(RouteGroupBuilder group)
    {
        group.MapPost("/admin/cleanup-dialogs", CleanupOrphanedDialogsAsync)
            .WithName("CleanupOrphanedDialogs")
            .WithMetadata(new ManagementEndpointErrorMetadata("Administrative dialog cleanup failed"))
            .Produces<CleanupDialogsResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);
    }

    private static async Task<IResult> GetOverviewAsync(
        [FromServices] PipelineDiagnosticsService diagnostics,
        CancellationToken ct)
    {
        PipelineOverviewDto overview = await diagnostics.GetOverviewAsync(ct).ConfigureAwait(false);
        return Results.Ok(overview);
    }

    private static IResult GetTopologyScript(
        [FromQuery] string? grantRole,
        [FromServices] TopologyManagementService topology)
    {
        TopologyScriptResponse response = topology.GenerateTopologyScript(grantRole);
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
        [FromServices] DeadLetterManagementService deadLetters,
        CancellationToken ct)
    {
        DeadLetterPeekResponse result = await deadLetters
            .PeekDeadLettersAsync(name, maxCount, ct)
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
        [FromServices] ScheduledMessageManagementService scheduledMessages,
        CancellationToken ct)
    {
        ScheduledMessagesResponse result = await scheduledMessages
            .ListScheduledMessagesAsync(maxCount, ct)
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
                detail: $"No pending scheduled message matching token '{result.TokenId}' was found.",
                statusCode: StatusCodes.Status404NotFound,
                extensions: new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["tokenId"] = result.TokenId,
                    ["cancelled"] = false,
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
                detail: $"No subscription matching message type '{request.MessageType}' and subscriber '{request.SubscriberService}' was found.",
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
}
