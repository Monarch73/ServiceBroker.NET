namespace ServiceBroker.Net.Client.Configuration;

internal sealed record ClientConfigurationSnapshot(
    ServiceBrokerClientOptions Options,
    IReadOnlyList<ClientEndpointRegistration> Endpoints,
    IReadOnlyList<Type> GlobalConsumeFilterTypes,
    IReadOnlyList<Type> GlobalSendFilterTypes,
    IReadOnlyList<Type> GlobalPublishFilterTypes,
    IReadOnlyDictionary<Type, RequestClientRegistration>? RequestClients = null,
    IReadOnlyList<StartupRecurringScheduleDefinition>? RecurringSchedules = null)
{
    public IReadOnlyDictionary<Type, RequestClientRegistration> RequestClients { get; } =
        RequestClients ?? new Dictionary<Type, RequestClientRegistration>();

    public IReadOnlyList<StartupRecurringScheduleDefinition> RecurringSchedules { get; } =
        RecurringSchedules ?? [];
}
