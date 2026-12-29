using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Management;

internal sealed partial class ManagementApiExceptionFilter : IEndpointFilter
{
    private const string DefaultFailureTitle = "Management operation failed";
    private const string ForbiddenTitle = "Operation forbidden";
    private const string ValidationFailedTitle = "Validation failed";
    private const string ResourceNotFoundTitle = "Resource not found";
    private const string ResourceConflictTitle = "Resource conflict";

    public async ValueTask<object?> InvokeAsync(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);

        ManagementEndpointErrorMetadata? metadata = context.HttpContext.GetEndpoint()?.Metadata
            .GetMetadata<ManagementEndpointErrorMetadata>();
        string failureTitle = metadata?.FailureTitle ?? DefaultFailureTitle;
        bool catchAll = metadata?.CatchAllNonFatalAsServiceUnavailable ?? false;

        try
        {
            return await next(context).ConfigureAwait(false);
        }
        catch (ManagementOperationForbiddenException ex)
        {
            return Results.Problem(
                title: ForbiddenTitle,
                detail: SensitiveDataRedactor.ScrubSecrets(ex.Message),
                statusCode: StatusCodes.Status403Forbidden);
        }
        catch (ManagementResourceNotFoundException ex)
        {
            return Results.Problem(
                title: ResourceNotFoundTitle,
                detail: SensitiveDataRedactor.ScrubSecrets(ex.Message),
                statusCode: StatusCodes.Status404NotFound);
        }
        catch (EndpointNotFoundException ex)
        {
            ILogger<ManagementApiExceptionFilter>? logger = context.HttpContext.RequestServices
                ?.GetService<ILogger<ManagementApiExceptionFilter>>();
            if (logger is not null && logger.IsEnabled(LogLevel.Warning))
            {
                LogEndpointNotFound(logger, context.HttpContext.Request.Path.Value ?? string.Empty, ex.EndpointName, ex.TargetServiceUri);
            }

            return Results.Problem(
                title: ResourceNotFoundTitle,
                detail: SensitiveDataRedactor.ScrubSecrets(ex.Message),
                statusCode: StatusCodes.Status404NotFound);
        }
        catch (ManagementOperationConflictException ex)
        {
            return Results.Problem(
                title: ResourceConflictTitle,
                detail: SensitiveDataRedactor.ScrubSecrets(ex.Message),
                statusCode: StatusCodes.Status409Conflict);
        }
        catch (Exception ex) when (ex is ManagementOperationValidationException or ServiceBrokerConfigurationException or MessageTooLargeException or MessageSerializationException)
        {
            return Results.Problem(
                title: ValidationFailedTitle,
                detail: SensitiveDataRedactor.ScrubSecrets(ex.Message),
                statusCode: StatusCodes.Status400BadRequest);
        }
        catch (BrokerUnavailableException ex)
        {
            return Results.Problem(
                title: failureTitle,
                detail: SensitiveDataRedactor.ScrubSecrets(ex.Message),
                statusCode: StatusCodes.Status503ServiceUnavailable);
        }
        catch (Exception ex) when (SqlTransientErrorDetector.IsSqlException(ex))
        {
            string scrubbed = SensitiveDataRedactor.ScrubSecrets(ex.Message);
            return SqlTransientErrorDetector.IsInvalidObjectName(ex)
                ? Results.Problem(
                    title: ResourceNotFoundTitle,
                    detail: scrubbed,
                    statusCode: StatusCodes.Status404NotFound)
                : Results.Problem(
                    title: failureTitle,
                    detail: scrubbed,
                    statusCode: StatusCodes.Status503ServiceUnavailable);
        }
        catch (Exception ex) when (catchAll && ex is not OutOfMemoryException and not OperationCanceledException)
        {
            return Results.Problem(
                title: failureTitle,
                detail: SensitiveDataRedactor.ScrubSecrets(ex.Message),
                statusCode: StatusCodes.Status503ServiceUnavailable);
        }
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.GrpcEndpointNotFound,
        EventName = "ManagementEndpointNotFound",
        Level = LogLevel.Warning,
        Message = "Management API call '{Path}' could not access endpoint '{EndpointName}' ('{ServiceUri}'). Either the Service Broker service does not exist in the current database or the SQL login lacks SEND and VIEW DEFINITION permissions on that service.")]
    private static partial void LogEndpointNotFound(ILogger logger, string path, string endpointName, string? serviceUri);
}
