namespace ServiceBroker.Net.Service.Management;

internal sealed record ManagementEndpointErrorMetadata(
    string FailureTitle,
    bool CatchAllNonFatalAsServiceUnavailable = false);
