using Microsoft.Extensions.Hosting;

namespace ServiceBroker.Net.Client;

/// <summary>
/// Marker interface identifying hosted background services owned by ServiceBroker.NET
/// so test harnesses can start and stop them alongside the client stream host.
/// </summary>
public interface IServiceBrokerHostedService : IHostedService
{
}
