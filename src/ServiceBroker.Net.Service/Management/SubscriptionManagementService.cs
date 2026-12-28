using Microsoft.Extensions.Options;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Durable publish/subscribe subscription listing and retirement service (<c>FR-049</c>).
/// </summary>
public sealed class SubscriptionManagementService
{
    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly ISubscriptionRegistry _subscriptions;
    private readonly ManagementOptions _options;

    /// <summary>
    /// Initializes a new instance of the <see cref="SubscriptionManagementService"/> class.
    /// </summary>
    public SubscriptionManagementService(
        ITopologyStateProvider topologyStateProvider,
        ISubscriptionRegistry subscriptions,
        IOptions<ManagementOptions>? options = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(subscriptions);

        _topologyStateProvider = topologyStateProvider;
        _subscriptions = subscriptions;
        _options = options?.Value ?? new ManagementOptions();
    }

    /// <summary>Lists all durable rows in <c>[sb].[Subscriptions]</c> (<c>FR-049</c>).</summary>
    public Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(CancellationToken cancellationToken = default) =>
        _subscriptions.ListSubscriptionsAsync(_topologyStateProvider.CurrentModel.SchemaName, cancellationToken);

    /// <summary>
    /// Permanently retires a subscription row (or all bindings for a message type and subscriber when
    /// <see cref="DeleteSubscriptionRequest.BindingKey"/> is <see langword="null"/>) in <c>[sb].[Subscriptions]</c> (<c>FR-049</c>).
    /// </summary>
    public Task<bool> DeleteSubscriptionAsync(DeleteSubscriptionRequest request, CancellationToken cancellationToken = default)
    {
        ManagementGuard.EnsureWriteAllowed(_options, "subscription deletion");
        ArgumentNullException.ThrowIfNull(request);

        if (string.IsNullOrWhiteSpace(request.MessageType) || string.IsNullOrWhiteSpace(request.SubscriberService))
        {
            throw new ManagementOperationValidationException("Both messageType and subscriberService are required.");
        }

        if (request.BindingKey is { Length: > SubscriptionBindingKey.MaxLength })
        {
            throw new ManagementOperationValidationException(
                $"Binding key length ({request.BindingKey.Length}) exceeds the maximum of {SubscriptionBindingKey.MaxLength} characters.");
        }

        return _subscriptions.DeleteSubscriptionAsync(
            _topologyStateProvider.CurrentModel.SchemaName,
            request.MessageType,
            request.SubscriberService,
            request.BindingKey,
            cancellationToken);
    }
}
