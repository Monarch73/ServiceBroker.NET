using Microsoft.AspNetCore.Mvc;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.TestBench.Models;
using ServiceBroker.Net.TestBench.Services;

namespace ServiceBroker.Net.TestBench.Api;

/// <summary>
/// OpenAPI-documented HTTP REST endpoints for <c>ServiceBroker.Net.TestBench</c> (<c>/api/testbench/...</c>, <c>FR-050</c>, <c>NFR-022</c>).
/// </summary>
public static class TestBenchRestEndpoints
{
    /// <summary>Maps all TestBench E2E orchestration, SQL inside-view, and guarded fault-injection routes.</summary>
    public static IEndpointRouteBuilder MapTestBenchRestApi(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);

        RouteGroupBuilder group = endpoints.MapGroup("/api/testbench").WithTags("ServiceBroker TestBench");

        group.MapGet("/sql/diagnostics", async (
            TestBenchSqlInspector inspector,
            CancellationToken ct) =>
        {
            try
            {
                SqlBrokerDiagnosticsDto dto = await inspector.QueryDiagnosticsAsync(ct).ConfigureAwait(false);
                return Results.Ok(dto);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException and not OperationCanceledException)
            {
                return Results.Problem(
                    title: "SQL diagnostics query failed",
                    detail: SensitiveDataRedactor.ScrubSecrets(ex.Message),
                    statusCode: StatusCodes.Status503ServiceUnavailable);
            }
        })
        .WithName("GetTestBenchSqlDiagnostics")
        .Produces<SqlBrokerDiagnosticsDto>(StatusCodes.Status200OK);

        group.MapGet("/overview", async (
            TestBenchClientOrchestrator orchestrator,
            CancellationToken ct) =>
        {
            PipelineOverviewDto overview = await orchestrator.GetPipelineOverviewAsync(ct).ConfigureAwait(false);
            return Results.Ok(overview);
        })
        .WithName("GetTestBenchPipelineOverview")
        .Produces<PipelineOverviewDto>(StatusCodes.Status200OK);

        group.MapPost("/messages/seed", async (
            [FromBody] SeedMessagesRequest request,
            TestBenchClientOrchestrator orchestrator,
            CancellationToken ct) =>
        {
            try
            {
                SeedMessagesResponse result = await orchestrator.SeedMessagesAsync(request, ct).ConfigureAwait(false);
                return Results.Ok(result);
            }
            catch (TestBenchSafetyException ex)
            {
                return Results.Json(new { error = ex.Message }, statusCode: StatusCodes.Status403Forbidden);
            }
            catch (ServiceBrokerConfigurationException ex)
            {
                return Results.BadRequest(new { error = ex.Message });
            }
        })
        .WithName("SeedTestMessages")
        .Produces<SeedMessagesResponse>(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status400BadRequest)
        .Produces(StatusCodes.Status403Forbidden);

        group.MapPost("/consumers/configure", async (
            [FromBody] ConfigureConsumerRequest request,
            TestBenchClientOrchestrator orchestrator,
            CancellationToken ct) =>
        {
            try
            {
                ConfigureConsumerResponse result = await orchestrator.ConfigureConsumerAsync(request, ct).ConfigureAwait(false);
                return Results.Ok(result);
            }
            catch (ServiceBrokerConfigurationException ex)
            {
                return Results.BadRequest(new { error = ex.Message });
            }
        })
        .WithName("ConfigureTestConsumer")
        .Produces<ConfigureConsumerResponse>(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status400BadRequest);

        group.MapGet("/consumers/{endpoint}/captured", (
            string endpoint,
            TestBenchClientOrchestrator orchestrator) =>
        {
            CapturedDeliveriesResponse captured = orchestrator.GetCapturedDeliveries(endpoint);
            return Results.Ok(captured);
        })
        .WithName("GetCapturedTestDeliveries")
        .Produces<CapturedDeliveriesResponse>(StatusCodes.Status200OK);

        group.MapDelete("/consumers/{endpoint}", async (
            string endpoint,
            TestBenchClientOrchestrator orchestrator,
            CancellationToken ct) =>
        {
            bool removed = await orchestrator.RemoveConsumerAsync(endpoint, ct).ConfigureAwait(false);
            return removed ? Results.Ok(new { removed = true }) : Results.NotFound(new { removed = false });
        })
        .WithName("RemoveTestConsumer")
        .Produces(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status404NotFound);

        group.MapPost("/faults/{action}", async (
            string action,
            [FromBody] FaultInjectionRequest? request,
            TestBenchSqlInspector inspector,
            CancellationToken ct) =>
        {
            try
            {
                FaultInjectionResponse result = await inspector.InjectGuardedFaultAsync(action, request, ct).ConfigureAwait(false);
                return Results.Ok(result);
            }
            catch (TestBenchSafetyException ex)
            {
                return Results.Json(new { error = ex.Message }, statusCode: StatusCodes.Status403Forbidden);
            }
            catch (ServiceBrokerConfigurationException ex)
            {
                return Results.BadRequest(new { error = ex.Message });
            }
        })
        .WithName("InjectGuardedFault")
        .Produces<FaultInjectionResponse>(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status400BadRequest)
        .Produces(StatusCodes.Status403Forbidden);

        return endpoints;
    }
}
