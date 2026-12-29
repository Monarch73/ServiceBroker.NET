using Microsoft.AspNetCore.Mvc;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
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

        group.MapGet("/sql/diagnostics", (
            TestBenchSqlInspector inspector,
            CancellationToken ct) =>
            ExecuteSafeAsync(async () =>
            {
                SqlBrokerDiagnosticsDto dto = await inspector.QueryDiagnosticsAsync(ct).ConfigureAwait(false);
                return Results.Ok(dto);
            }))
        .WithName("GetTestBenchSqlDiagnostics")
        .Produces<SqlBrokerDiagnosticsDto>(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status400BadRequest)
        .Produces(StatusCodes.Status503ServiceUnavailable);

        group.MapGet("/overview", (
            TestBenchClientOrchestrator orchestrator,
            CancellationToken ct) =>
            ExecuteSafeAsync(async () =>
            {
                PipelineOverviewDto overview = await orchestrator.GetPipelineOverviewAsync(ct).ConfigureAwait(false);
                return Results.Ok(overview);
            }))
        .WithName("GetTestBenchPipelineOverview")
        .Produces<PipelineOverviewDto>(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status503ServiceUnavailable);

        group.MapPost("/messages/seed", (
            [FromBody] SeedMessagesRequest request,
            TestBenchClientOrchestrator orchestrator,
            CancellationToken ct) =>
            ExecuteSafeAsync(async () =>
            {
                SeedMessagesResponse result = await orchestrator.SeedMessagesAsync(request, ct).ConfigureAwait(false);
                return Results.Ok(result);
            }))
        .WithName("SeedTestMessages")
        .Produces<SeedMessagesResponse>(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status400BadRequest)
        .Produces(StatusCodes.Status403Forbidden)
        .Produces(StatusCodes.Status503ServiceUnavailable)
        .Produces(StatusCodes.Status504GatewayTimeout);

        group.MapPost("/consumers/configure", (
            [FromBody] ConfigureConsumerRequest request,
            TestBenchClientOrchestrator orchestrator,
            CancellationToken ct) =>
            ExecuteSafeAsync(async () =>
            {
                ConfigureConsumerResponse result = await orchestrator.ConfigureConsumerAsync(request, ct).ConfigureAwait(false);
                return Results.Ok(result);
            }))
        .WithName("ConfigureTestConsumer")
        .Produces<ConfigureConsumerResponse>(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status400BadRequest)
        .Produces(StatusCodes.Status503ServiceUnavailable);

        group.MapGet("/consumers/{endpoint}/captured", (
            string endpoint,
            TestBenchClientOrchestrator orchestrator) =>
            ExecuteSafe(() =>
            {
                CapturedDeliveriesResponse captured = orchestrator.GetCapturedDeliveries(endpoint);
                return Results.Ok(captured);
            }))
        .WithName("GetCapturedTestDeliveries")
        .Produces<CapturedDeliveriesResponse>(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status400BadRequest);

        group.MapDelete("/consumers/{endpoint}", (
            string endpoint,
            TestBenchClientOrchestrator orchestrator,
            CancellationToken ct) =>
            ExecuteSafeAsync(async () =>
            {
                bool removed = await orchestrator.RemoveConsumerAsync(endpoint, ct).ConfigureAwait(false);
                return removed ? Results.Ok(new { removed = true }) : Results.NotFound(new { removed = false });
            }))
        .WithName("RemoveTestConsumer")
        .Produces(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status400BadRequest)
        .Produces(StatusCodes.Status404NotFound);

        group.MapPost("/faults/{action}", (
            string action,
            [FromBody] FaultInjectionRequest? request,
            TestBenchSqlInspector inspector,
            CancellationToken ct) =>
            ExecuteSafeAsync(async () =>
            {
                FaultInjectionResponse result = await inspector.InjectGuardedFaultAsync(action, request, ct).ConfigureAwait(false);
                return Results.Ok(result);
            }))
        .WithName("InjectGuardedFault")
        .Produces<FaultInjectionResponse>(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status400BadRequest)
        .Produces(StatusCodes.Status403Forbidden)
        .Produces(StatusCodes.Status503ServiceUnavailable);

        group.MapPost("/benchmark/run", (
            [FromBody] BenchmarkRunRequest request,
            TestBenchBenchmarkRunner runner,
            CancellationToken ct) =>
            ExecuteSafeAsync(async () =>
            {
                BenchmarkRunResponse result = await runner.RunAsync(request, ct).ConfigureAwait(false);
                return Results.Ok(result);
            }))
        .WithName("RunTestBenchBenchmark")
        .Produces<BenchmarkRunResponse>(StatusCodes.Status200OK)
        .Produces(StatusCodes.Status400BadRequest)
        .Produces(StatusCodes.Status503ServiceUnavailable)
        .Produces(StatusCodes.Status504GatewayTimeout);

        return endpoints;
    }

    private static async Task<IResult> ExecuteSafeAsync(Func<Task<IResult>> action)
    {
        try
        {
            return await action().ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException and not OperationCanceledException)
        {
            return MapException(ex);
        }
    }

    private static IResult ExecuteSafe(Func<IResult> action)
    {
        try
        {
            return action();
        }
        catch (Exception ex) when (ex is not OutOfMemoryException and not OperationCanceledException)
        {
            return MapException(ex);
        }
    }

    private static IResult MapException(Exception ex)
    {
        string scrubbed = SensitiveDataRedactor.ScrubSecrets(ex.Message);
        return ex switch
        {
            TestBenchSafetyException => Results.Json(new { error = scrubbed }, statusCode: StatusCodes.Status403Forbidden),
            EndpointNotFoundException => Results.Problem(
                title: "Endpoint not found",
                detail: scrubbed,
                statusCode: StatusCodes.Status404NotFound),
            ServiceBrokerConfigurationException => Results.BadRequest(new { error = scrubbed }),
            RequestTimeoutException => Results.Problem(
                title: "TestBench request timed out",
                detail: scrubbed,
                statusCode: StatusCodes.Status504GatewayTimeout),
            _ => Results.Problem(
                title: "TestBench operation failed",
                detail: scrubbed,
                statusCode: StatusCodes.Status503ServiceUnavailable),
        };
    }
}
