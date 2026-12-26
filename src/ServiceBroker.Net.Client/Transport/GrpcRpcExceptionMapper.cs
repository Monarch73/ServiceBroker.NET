using Grpc.Core;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Shared mapper translating gRPC <see cref="RpcException"/> failures into strongly typed
/// <see cref="ServiceBrokerException"/> instances with sensitive details scrubbed.
/// </summary>
internal static class GrpcRpcExceptionMapper
{
    public static Exception Translate(RpcException ex, string contextMessage)
    {
        ArgumentNullException.ThrowIfNull(ex);
        string detail = SensitiveDataRedactor.ScrubSecrets(ex.Status.Detail);

        return ex.StatusCode switch
        {
            StatusCode.Unauthenticated =>
                new BrokerAuthenticationException($"{contextMessage} ({detail})", ex),
            StatusCode.PermissionDenied =>
                new BrokerAuthorizationException($"{contextMessage} ({detail})", ex),
            StatusCode.Unavailable or StatusCode.DeadlineExceeded =>
                new BrokerUnavailableException($"{contextMessage} ({detail})", ex),
            StatusCode.InvalidArgument =>
                new ServiceBrokerConfigurationException($"{contextMessage} ({detail})", ex),
            _ => new BrokerUnavailableException($"{contextMessage} [gRPC {ex.StatusCode}: {detail}]", ex),
        };
    }

    public static Exception? TranslateTemporaryRegistration(RpcException ex, string endpointName, string contextMessage)
    {
        ArgumentNullException.ThrowIfNull(ex);
        string detail = SensitiveDataRedactor.ScrubSecrets(ex.Status.Detail);

        return ex.StatusCode switch
        {
            StatusCode.ResourceExhausted =>
                new TemporaryEndpointLimitExceededException(endpointName, maxTemporaryEndpoints: 0, $"{contextMessage} ({detail})", ex),
            StatusCode.FailedPrecondition =>
                new ServiceBrokerConfigurationException($"{contextMessage} ({detail})", ex),
            _ => null,
        };
    }
}
