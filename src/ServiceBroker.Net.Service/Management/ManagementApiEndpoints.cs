using Microsoft.AspNetCore.Mvc;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Service.Infrastructure;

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

        RouteGroupBuilder group = endpoints.MapGroup(ApiRoutePrefix).WithTags(ApiTag);

        group.MapGet("/diagnostics/overview", async (
            ServiceBrokerManagementService management,
            CancellationToken ct) =>
        {
            try
            {
                PipelineOverviewDto overview = await management.GetOverviewAsync(ct).ConfigureAwait(false);
                return Results.Ok(overview);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException and not OperationCanceledException)
            {
                return Results.Problem(
                    title: "Diagnostics query failed",
                    detail: SensitiveDataRedactor.ScrubSecrets(ex.Message),
                    statusCode: StatusCodes.Status503ServiceUnavailable);
            }
        })
        .WithName("GetPipelineOverview")
        .Produces<PipelineOverviewDto>(StatusCodes.Status200OK);

        group.MapGet("/topology/script", (
            [FromQuery] string? grantRole,
            ServiceBrokerManagementService management) =>
        {
            try
            {
                TopologyScriptResponse response = management.GenerateTopologyScript(grantRole);
                return Results.Ok(response);
            }
            catch (ServiceBrokerConfigurationException ex)
            {
                return Results.BadRequest(new { error = ex.Message });
            }
        })
        .WithName("GetTopologyScript")
        .Produces<TopologyScriptResponse>(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status400BadRequest);

        group.MapPost("/topology/validate", async (
            ServiceBrokerManagementService management,
            CancellationToken ct) =>
        {
            try
            {
                TopologyValidationReport report = await management.ValidateTopologyAsync(ct).ConfigureAwait(false);
                return Results.Ok(report);
            }
            catch (SqlException ex)
            {
                return MapSqlError(ex, "Topology validation failed");
            }
        })
        .WithName("ValidateTopology")
        .Produces<TopologyValidationReport>(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status503ServiceUnavailable);

        group.MapGet("/endpoints/{name}/dlq", async (
            string name,
            [FromQuery] int? maxCount,
            ServiceBrokerManagementService management,
            CancellationToken ct) =>
        {
            try
            {
                DeadLetterPeekResponse result = await management
                    .PeekDeadLettersAsync(name, maxCount, ct)
                    .ConfigureAwait(false);
                return Results.Ok(result);
            }
            catch (ServiceBrokerConfigurationException ex)
            {
                return Results.BadRequest(new { error = ex.Message });
            }
            catch (SqlException ex)
            {
                return MapSqlError(ex, "DLQ peek failed");
            }
        })
        .WithName("PeekEndpointDlq")
        .Produces<DeadLetterPeekResponse>(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status400BadRequest)
        .Produces(StatusCodes.Status404NotFound)
        .Produces(StatusCodes.Status503ServiceUnavailable);

        group.MapPost("/endpoints/{name}/dlq/replay", async (
            string name,
            [FromBody] DeadLetterReplayRequest? request,
            ServiceBrokerManagementService management,
            CancellationToken ct) =>
        {
            try
            {
                DeadLetterReplayResponse result = await management
                    .ReplayDeadLettersAsync(name, request, ct)
                    .ConfigureAwait(false);
                return Results.Ok(result);
            }
            catch (ManagementOperationForbiddenException ex)
            {
                return Results.Json(new { error = ex.Message }, statusCode: StatusCodes.Status403Forbidden);
            }
            catch (Exception ex) when (ex is ManagementOperationValidationException or ServiceBrokerConfigurationException)
            {
                return Results.BadRequest(new { error = ex.Message });
            }
            catch (SqlException ex)
            {
                return MapSqlError(ex, "DLQ replay failed");
            }
        })
        .WithName("ReplayEndpointDlq")
        .Produces<DeadLetterReplayResponse>(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status400BadRequest)
        .Produces(StatusCodes.Status403Forbidden)
        .Produces(StatusCodes.Status404NotFound)
        .Produces(StatusCodes.Status503ServiceUnavailable);

        group.MapDelete("/endpoints/{name}/dlq", async (
            string name,
            [FromBody] DeadLetterPurgeRequest? request,
            ServiceBrokerManagementService management,
            CancellationToken ct) =>
        {
            try
            {
                DeadLetterPurgeResponse result = await management
                    .PurgeDeadLettersAsync(name, request, ct)
                    .ConfigureAwait(false);
                return Results.Ok(result);
            }
            catch (ManagementOperationForbiddenException ex)
            {
                return Results.Json(new { error = ex.Message }, statusCode: StatusCodes.Status403Forbidden);
            }
            catch (Exception ex) when (ex is ManagementOperationValidationException or ServiceBrokerConfigurationException)
            {
                return Results.BadRequest(new { error = ex.Message });
            }
            catch (SqlException ex)
            {
                return MapSqlError(ex, "DLQ purge failed");
            }
        })
        .WithName("PurgeEndpointDlq")
        .Produces<DeadLetterPurgeResponse>(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status400BadRequest)
        .Produces(StatusCodes.Status403Forbidden)
        .Produces(StatusCodes.Status404NotFound)
        .Produces(StatusCodes.Status503ServiceUnavailable);

        group.MapGet("/subscriptions", async (
            ServiceBrokerManagementService management,
            CancellationToken ct) =>
        {
            try
            {
                IReadOnlyList<SubscriptionDto> subscriptions = await management.ListSubscriptionsAsync(ct).ConfigureAwait(false);
                return Results.Ok(subscriptions);
            }
            catch (SqlException ex)
            {
                return MapSqlError(ex, "Subscription listing failed");
            }
        })
        .WithName("ListSubscriptions")
        .Produces<IReadOnlyList<SubscriptionDto>>(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status503ServiceUnavailable);

        group.MapDelete("/subscriptions", async (
            [FromBody] DeleteSubscriptionRequest request,
            ServiceBrokerManagementService management,
            CancellationToken ct) =>
        {
            try
            {
                bool deleted = await management.DeleteSubscriptionAsync(request, ct).ConfigureAwait(false);
                return deleted
                    ? Results.Ok(new { deleted = true })
                    : Results.NotFound(new { deleted = false });
            }
            catch (ManagementOperationForbiddenException ex)
            {
                return Results.Json(new { error = ex.Message }, statusCode: StatusCodes.Status403Forbidden);
            }
            catch (Exception ex) when (ex is ManagementOperationValidationException or ServiceBrokerConfigurationException)
            {
                return Results.BadRequest(new { error = ex.Message });
            }
            catch (SqlException ex)
            {
                return MapSqlError(ex, "Subscription deletion failed");
            }
        })
        .WithName("DeleteSubscription")
        .Produces(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status404NotFound)
        .Produces(StatusCodes.Status400BadRequest)
        .Produces(StatusCodes.Status403Forbidden)
        .Produces(StatusCodes.Status503ServiceUnavailable);

        group.MapPost("/admin/cleanup-dialogs", async (
            [FromBody] CleanupDialogsRequest? request,
            ServiceBrokerManagementService management,
            CancellationToken ct) =>
        {
            try
            {
                CleanupDialogsResponse result = await management
                    .CleanupOrphanedDialogsAsync(request, ct)
                    .ConfigureAwait(false);
                return Results.Ok(result);
            }
            catch (ManagementOperationForbiddenException ex)
            {
                return Results.Json(new { error = ex.Message }, statusCode: StatusCodes.Status403Forbidden);
            }
            catch (ManagementOperationValidationException ex)
            {
                return Results.BadRequest(new { error = ex.Message });
            }
            catch (SqlException ex)
            {
                return MapSqlError(ex, "Administrative dialog cleanup failed");
            }
        })
        .WithName("CleanupOrphanedDialogs")
        .Produces<CleanupDialogsResponse>(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status400BadRequest)
        .Produces(StatusCodes.Status403Forbidden)
        .Produces(StatusCodes.Status503ServiceUnavailable);

        return endpoints;
    }

    private static IResult MapSqlError(SqlException ex, string contextTitle)
    {
        string scrubbed = SensitiveDataRedactor.ScrubSecrets(ex.Message);
        if (ex.Number == SqlErrorNumbers.InvalidObjectName)
        {
            return Results.NotFound(new { error = scrubbed });
        }

        return Results.Problem(
            title: contextTitle,
            detail: scrubbed,
            statusCode: StatusCodes.Status503ServiceUnavailable);
    }
}
