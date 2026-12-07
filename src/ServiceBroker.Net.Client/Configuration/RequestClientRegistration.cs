namespace ServiceBroker.Net.Client.Configuration;

internal sealed record RequestClientRegistration(string? DestinationEndpoint, TimeSpan? DefaultTimeout);
