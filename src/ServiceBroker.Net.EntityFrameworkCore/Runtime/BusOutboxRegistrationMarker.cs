namespace ServiceBroker.Net.EntityFrameworkCore.Runtime;

internal sealed class BusOutboxRegistrationMarker
{
    public BusOutboxRegistrationMarker(Type dbContextType)
    {
        ArgumentNullException.ThrowIfNull(dbContextType);
        DbContextType = dbContextType;
    }

    public Type DbContextType { get; }
}
