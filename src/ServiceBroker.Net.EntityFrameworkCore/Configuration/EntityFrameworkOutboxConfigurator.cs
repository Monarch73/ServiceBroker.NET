using System.Data;

namespace ServiceBroker.Net.EntityFrameworkCore.Configuration;

internal sealed class EntityFrameworkOutboxConfigurator : IEntityFrameworkOutboxConfigurator
{
    private readonly EfCoreOutboxOptions _options = new();

    public TimeSpan QueryDelay
    {
        get => _options.QueryDelay;
        set => _options.QueryDelay = value;
    }

    public int QueryMessageLimit
    {
        get => _options.QueryMessageLimit;
        set => _options.QueryMessageLimit = value;
    }

    public TimeSpan LockDuration
    {
        get => _options.LockDuration;
        set => _options.LockDuration = value;
    }

    public TimeSpan DuplicateDetectionWindow
    {
        get => _options.DuplicateDetectionWindow;
        set => _options.DuplicateDetectionWindow = value;
    }

    public TimeSpan? OutboxRetentionWindow
    {
        get => _options.OutboxRetentionWindow;
        set => _options.OutboxRetentionWindow = value;
    }

    public TimeSpan InboxCleanupInterval
    {
        get => _options.InboxCleanupInterval;
        set => _options.InboxCleanupInterval = value;
    }

    public int CleanupBatchSize
    {
        get => _options.CleanupBatchSize;
        set => _options.CleanupBatchSize = value;
    }

    public TimeSpan DeliveryRetryBaseDelay
    {
        get => _options.DeliveryRetryBaseDelay;
        set => _options.DeliveryRetryBaseDelay = value;
    }

    public TimeSpan DeliveryRetryMaxDelay
    {
        get => _options.DeliveryRetryMaxDelay;
        set => _options.DeliveryRetryMaxDelay = value;
    }

    public IsolationLevel IsolationLevel
    {
        get => _options.IsolationLevel;
        set => _options.IsolationLevel = value;
    }

    public bool DisableDeliveryService
    {
        get => _options.DisableDeliveryService;
        set => _options.DisableDeliveryService = value;
    }

    public bool DisableInboxCleanupService
    {
        get => _options.DisableInboxCleanupService;
        set => _options.DisableInboxCleanupService = value;
    }

    public IEntityFrameworkOutboxConfigurator UseBusOutbox()
    {
        _options.UseBusOutbox = true;
        return this;
    }

    public IEntityFrameworkOutboxConfigurator UseSqlServer()
    {
        _options.LockStrategyKind = OutboxLockStrategyKind.SqlServer;
        _options.CustomLockStrategyType = null;
        return this;
    }

    public IEntityFrameworkOutboxConfigurator UsePostgres()
    {
        _options.LockStrategyKind = OutboxLockStrategyKind.Postgres;
        _options.CustomLockStrategyType = null;
        return this;
    }

    public IEntityFrameworkOutboxConfigurator UseGenericPolling()
    {
        _options.LockStrategyKind = OutboxLockStrategyKind.Generic;
        _options.CustomLockStrategyType = null;
        return this;
    }

    public IEntityFrameworkOutboxConfigurator UseLockStrategy<TStrategy>()
        where TStrategy : class
    {
        _options.LockStrategyKind = OutboxLockStrategyKind.Custom;
        _options.CustomLockStrategyType = typeof(TStrategy);
        return this;
    }

    internal EfCoreOutboxOptions BuildOptions()
    {
        _options.Validate();
        return _options;
    }
}
