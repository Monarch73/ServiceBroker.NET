using System.Data;
using ServiceBroker.Net.EntityFrameworkCore.Locking;
using ServiceBroker.Net.Sagas;

namespace ServiceBroker.Net.EntityFrameworkCore.Configuration;

internal sealed class EfCoreSagaRepositoryConfigurator : IEfCoreSagaRepositoryConfigurator
{
    private readonly EfCoreSagaRepositoryOptions _options = new();

    public SagaConcurrencyMode ConcurrencyMode
    {
        get => _options.ConcurrencyMode;
        set => _options.ConcurrencyMode = value;
    }

    public IsolationLevel IsolationLevel
    {
        get => _options.IsolationLevel;
        set => _options.IsolationLevel = value;
    }

    public int MaxConcurrencyRetries
    {
        get => _options.MaxConcurrencyRetries;
        set => _options.MaxConcurrencyRetries = value;
    }

    public TimeSpan RetryBaseDelay
    {
        get => _options.RetryBaseDelay;
        set => _options.RetryBaseDelay = value;
    }

    public TimeSpan RetryMaxDelay
    {
        get => _options.RetryMaxDelay;
        set => _options.RetryMaxDelay = value;
    }

    public IEfCoreSagaRepositoryConfigurator UseSqlServer()
    {
        _options.LockStrategyKind = SagaLockStrategyKind.SqlServer;
        _options.CustomLockStrategyType = null;
        return this;
    }

    public IEfCoreSagaRepositoryConfigurator UsePostgres()
    {
        _options.LockStrategyKind = SagaLockStrategyKind.Postgres;
        _options.CustomLockStrategyType = null;
        return this;
    }

    public IEfCoreSagaRepositoryConfigurator UseGenericLocking()
    {
        _options.LockStrategyKind = SagaLockStrategyKind.Generic;
        _options.CustomLockStrategyType = null;
        return this;
    }

    public IEfCoreSagaRepositoryConfigurator UseLockStrategy<TStrategy>()
        where TStrategy : class, ISagaLockStrategy
    {
        _options.LockStrategyKind = SagaLockStrategyKind.Custom;
        _options.CustomLockStrategyType = typeof(TStrategy);
        return this;
    }

    internal EfCoreSagaRepositoryOptions BuildOptions()
    {
        _options.Validate();
        return _options;
    }
}
