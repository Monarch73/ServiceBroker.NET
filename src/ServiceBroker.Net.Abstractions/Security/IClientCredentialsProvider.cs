namespace ServiceBroker.Net.Security;

/// <summary>
/// Provides per-call authentication metadata headers for outgoing ServiceBroker.NET client requests
/// without coupling consumers to gRPC or ASP.NET Core transport types.
/// </summary>
public interface IClientCredentialsProvider
{
    /// <summary>
    /// Applies per-call authentication metadata headers (for example <c>authorization</c> or <c>x-sb-api-key</c>)
    /// to the outgoing call header dictionary.
    /// </summary>
    /// <param name="headers">The mutable outgoing call header dictionary for the current RPC.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A <see cref="ValueTask"/> that completes once headers have been populated.</returns>
    ValueTask ApplyCredentialsAsync(
        IDictionary<string, string> headers,
        CancellationToken cancellationToken = default);
}
