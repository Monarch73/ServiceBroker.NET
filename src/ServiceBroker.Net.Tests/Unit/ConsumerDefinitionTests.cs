using System.Reflection;
using System.Reflection.Emit;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for <see cref="ConsumerDefinition{TConsumer}"/> discovery, DI filter registration,
/// precedence (<c>Global &lt; Definition &lt; Explicit</c>), and validation.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ConsumerDefinitionTests
{
    [TestMethod]
    public void AddConsumer_ExplicitDefinition_AppliesSettingsPoliciesAndRegistersFiltersInDi()
    {
        var services = new ServiceCollection();
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(static o => o.ServiceAddress = new Uri("http://localhost:5001"));
            cfg.AddConsumer<DefTestOrderConsumer, DefTestOrderConsumerDefinition>();
            cfg.ConfigureEndpoints();
        });

        using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        ClientConfigurationSnapshot snapshot = provider.GetRequiredService<ClientConfigurationSnapshot>();

        ClientEndpointRegistration ep = snapshot.Endpoints.Single(static e => e.EndpointName == "def-orders");
        Assert.AreEqual(4, ep.ConcurrencyLimit);
        Assert.AreEqual(3, ep.ImmediateRetryPolicy.RetryLimit);
        Assert.AreEqual(2, ep.DelayedRedeliveryPolicy.RetryLimit);
        Assert.IsNotNull(ep.KillSwitchPolicy);
        Assert.AreEqual(7, ep.KillSwitchPolicy.ActivationThreshold);
        Assert.IsNotNull(ep.CircuitBreakerPolicy);
        Assert.AreEqual(6, ep.CircuitBreakerPolicy.ActiveThreshold);
        Assert.IsNotNull(ep.RateLimitPolicy);
        Assert.AreEqual(12, ep.RateLimitPolicy.PermitLimit);
        Assert.AreEqual(RateLimitAlgorithm.FixedWindow, ep.RateLimitPolicy.Algorithm);
        CollectionAssert.AreEqual(new[] { typeof(DefTestEndpointFilter) }, ep.EndpointConsumeFilterTypes.ToArray());

        using IServiceScope scope = provider.CreateScope();
        Assert.IsNotNull(scope.ServiceProvider.GetService<DefTestEndpointFilter>());
        Assert.IsNotNull(scope.ServiceProvider.GetService<DefTestOrderConsumer>());
    }

    [TestMethod]
    public void AddConsumers_AssemblyScan_DiscoversConsumerDefinitionAndRegistersScopedFilter()
    {
        var services = new ServiceCollection();
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(static o => o.ServiceAddress = new Uri("http://localhost:5001"));
            cfg.AddConsumers(typeof(ConsumerDefinitionTests).Assembly);
            cfg.ConfigureEndpoints();
        });

        using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        ClientConfigurationSnapshot snapshot = provider.GetRequiredService<ClientConfigurationSnapshot>();

        ClientEndpointRegistration ep = snapshot.Endpoints.Single(static e => e.EndpointName == "def-orders");
        Assert.AreEqual(4, ep.ConcurrencyLimit);
        CollectionAssert.AreEqual(new[] { typeof(DefTestEndpointFilter) }, ep.EndpointConsumeFilterTypes.ToArray());

        using IServiceScope scope = provider.CreateScope();
        Assert.IsNotNull(scope.ServiceProvider.GetService<DefTestEndpointFilter>());
    }

    [TestMethod]
    public void ConfigureEndpoints_Precedence_GlobalLessThanDefinitionLessThanExplicitWithZeroDuplicateFilters()
    {
        int explicitCallbackInvocations = 0;
        var services = new ServiceCollection();
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(static o => o.ServiceAddress = new Uri("http://localhost:5001"));
            cfg.AddConsumeFilter<DefTestGlobalFilter>();
            cfg.UseImmediateRetry(static r => r.Immediate(1));
            cfg.UseKillSwitch(static k => k.SetActivationThreshold(20));
            cfg.UseCircuitBreaker(static cb => cb.ActiveThreshold = 15);
            cfg.UseRateLimit(5, TimeSpan.FromSeconds(10));

            cfg.ReceiveEndpoint("def-orders", ep =>
            {
                explicitCallbackInvocations++;
                ep.ConcurrencyLimit = 1; // Explicit reset back to default must still override definition's 4
                ep.UseImmediateRetry(static r => r.Immediate(5));
                ep.UseKillSwitch(static k => k.None());
                ep.AddConsumeFilter<DefTestEndpointFilter>(); // Intentionally overlaps with definition filter
                ep.AddConsumeFilter<DefTestExplicitFilter>();
            });

            cfg.AddConsumer<DefTestOrderConsumer, DefTestOrderConsumerDefinition>();
            cfg.ConfigureEndpoints();
        });

        using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        ClientConfigurationSnapshot snapshot = provider.GetRequiredService<ClientConfigurationSnapshot>();

        Assert.AreEqual(1, explicitCallbackInvocations);

        ClientEndpointRegistration ep = snapshot.Endpoints.Single(static e => e.EndpointName == "def-orders");
        Assert.AreEqual(1, ep.ConcurrencyLimit);
        Assert.AreEqual(5, ep.ImmediateRetryPolicy.RetryLimit);
        Assert.IsNull(ep.KillSwitchPolicy);
        Assert.IsNotNull(ep.CircuitBreakerPolicy);
        Assert.AreEqual(6, ep.CircuitBreakerPolicy.ActiveThreshold);
        Assert.IsNotNull(ep.RateLimitPolicy);
        Assert.AreEqual(RateLimitAlgorithm.FixedWindow, ep.RateLimitPolicy.Algorithm);
        Assert.AreEqual(12, ep.RateLimitPolicy.PermitLimit);
        CollectionAssert.AreEqual(
            new[] { typeof(DefTestGlobalFilter) },
            snapshot.GlobalConsumeFilterTypes.ToArray());
        CollectionAssert.AreEqual(
            new[] { typeof(DefTestEndpointFilter), typeof(DefTestExplicitFilter) },
            ep.EndpointConsumeFilterTypes.ToArray());

        using IServiceScope scope = provider.CreateScope();
        Assert.IsNotNull(scope.ServiceProvider.GetService<DefTestGlobalFilter>());
        Assert.IsNotNull(scope.ServiceProvider.GetService<DefTestEndpointFilter>());
        Assert.IsNotNull(scope.ServiceProvider.GetService<DefTestExplicitFilter>());
    }

    [TestMethod]
    public void ConfigureEndpoints_ExplicitlyBoundConsumer_SkipsAutoBindingToDefinitionEndpointName()
    {
        var services = new ServiceCollection();
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(static o => o.ServiceAddress = new Uri("http://localhost:5001"));
            cfg.AddConsumer<DefTestOrderConsumer, DefTestOrderConsumerDefinition>();
            cfg.ReceiveEndpoint("custom-orders", static ep =>
            {
                ep.ConfigureConsumer<DefTestOrderConsumer>();
                ep.ConcurrencyLimit = 9;
                ep.AddConsumeFilter<DefTestExplicitFilter>();
            });
            cfg.ConfigureEndpoints();
        });

        using ServiceProvider provider = services.BuildServiceProvider();
        ClientConfigurationSnapshot snapshot = provider.GetRequiredService<ClientConfigurationSnapshot>();

        Assert.IsFalse(snapshot.Endpoints.Any(static e => e.EndpointName == "def-orders"));
        ClientEndpointRegistration ep = snapshot.Endpoints.Single(static e => e.EndpointName == "custom-orders");
        Assert.AreEqual(9, ep.ConcurrencyLimit);
        Assert.AreEqual(3, ep.ImmediateRetryPolicy.RetryLimit);
        CollectionAssert.AreEqual(
            new[] { typeof(DefTestEndpointFilter), typeof(DefTestExplicitFilter) },
            ep.EndpointConsumeFilterTypes.ToArray());
    }

    [TestMethod]
    public void AddConsumer_ExplicitDefinition_OverridesScannedDefinition()
    {
        Assembly scannedAssembly = BuildDynamicDefinitionAssembly(
            "ServiceBroker.Tests.DynamicOverrideScan",
            typeof(DefTestOverrideConsumer),
            [new DynamicDefinitionSpec("ScannedOverrideDef", HasPublicParameterlessCtor: true, EndpointName: "scanned-override", ConcurrentMessageLimit: 3)]);

        var services = new ServiceCollection();
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(static o => o.ServiceAddress = new Uri("http://localhost:5001"));
            cfg.AddConsumers(scannedAssembly);
            cfg.AddConsumer<DefTestOverrideConsumer, DefTestOrderOverrideDefinition>();
            cfg.ConfigureEndpoints();
        });

        using ServiceProvider provider = services.BuildServiceProvider();
        ClientConfigurationSnapshot snapshot = provider.GetRequiredService<ClientConfigurationSnapshot>();

        Assert.IsFalse(snapshot.Endpoints.Any(static e => e.EndpointName == "scanned-override"));
        ClientEndpointRegistration ep = snapshot.Endpoints.Single(static e => e.EndpointName == "def-orders-override");
        Assert.AreEqual(12, ep.ConcurrencyLimit);
    }

    [TestMethod]
    public void AddConsumers_DuplicateDistinctScannedDefinitions_ThrowsConfigurationException()
    {
        Assembly dynamicAssembly = BuildDynamicDefinitionAssembly(
            "ServiceBroker.Tests.DynamicDuplicateDefs",
            typeof(DefTestOrderConsumer),
            [
                new DynamicDefinitionSpec("FirstDef", HasPublicParameterlessCtor: true),
                new DynamicDefinitionSpec("SecondDef", HasPublicParameterlessCtor: true),
            ]);

        var configurator = new ServiceBrokerClientConfigurator();
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => configurator.AddConsumers(dynamicAssembly));
    }

    [TestMethod]
    public void AddConsumers_ScannedDefinitionWithoutPublicParameterlessConstructor_ThrowsConfigurationException()
    {
        Assembly dynamicAssembly = BuildDynamicDefinitionAssembly(
            "ServiceBroker.Tests.DynamicNoCtorDef",
            typeof(DefTestOrderConsumer),
            [new DynamicDefinitionSpec("NoDefaultCtorDef", HasPublicParameterlessCtor: false)]);

        var configurator = new ServiceBrokerClientConfigurator();
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => configurator.AddConsumers(dynamicAssembly));
    }

    [TestMethod]
    public void AddConsumer_InvalidDefinitions_ThrowConfigurationException()
    {
        // Keep invalid definition types inside a dynamic assembly so assembly-scan tests on this test assembly remain valid.
        Assembly dynamicAssembly = BuildDynamicDefinitionAssembly(
            "ServiceBroker.Tests.DynamicInvalidDefs",
            typeof(DefTestOrderConsumer),
            [
                new DynamicDefinitionSpec("NoCtorDef", HasPublicParameterlessCtor: false),
                new DynamicDefinitionSpec("InvalidEndpointNameDef", HasPublicParameterlessCtor: true, EndpointName: "INVALID UPPERCASE"),
                new DynamicDefinitionSpec("InvalidConcurrencyDef", HasPublicParameterlessCtor: true, ConcurrentMessageLimit: 0),
            ]);

        var configurator = new ServiceBrokerClientConfigurator();
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            InvokeExplicitAddConsumer(configurator, typeof(DefTestOrderConsumer), dynamicAssembly.GetType("NoCtorDef")!));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            InvokeExplicitAddConsumer(configurator, typeof(DefTestOrderConsumer), dynamicAssembly.GetType("InvalidEndpointNameDef")!));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            InvokeExplicitAddConsumer(configurator, typeof(DefTestOrderConsumer), dynamicAssembly.GetType("InvalidConcurrencyDef")!));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            configurator.AddConsumer<DefTestOrderConsumer, MismatchedTargetDefinition>());
    }

    private static void InvokeExplicitAddConsumer(ServiceBrokerClientConfigurator configurator, Type consumerType, Type definitionType)
    {
        MethodInfo method = typeof(ServiceBrokerClientConfigurator)
            .GetMethods(BindingFlags.Public | BindingFlags.Instance)
            .Single(static m => m.Name == nameof(IServiceBrokerClientConfigurator.AddConsumer) && m.GetGenericArguments().Length == 2);

        try
        {
            method.MakeGenericMethod(consumerType, definitionType).Invoke(configurator, null);
        }
        catch (TargetInvocationException ex) when (ex.InnerException is not null)
        {
            throw ex.InnerException;
        }
    }

    private static AssemblyBuilder BuildDynamicDefinitionAssembly(
        string assemblyName,
        Type consumerType,
        IReadOnlyList<DynamicDefinitionSpec> definitions)
    {
        AssemblyBuilder asmBuilder = AssemblyBuilder.DefineDynamicAssembly(new AssemblyName(assemblyName), AssemblyBuilderAccess.Run);
        ModuleBuilder moduleBuilder = asmBuilder.DefineDynamicModule("Main");
        Type baseType = typeof(ConsumerDefinition<>).MakeGenericType(consumerType);
        ConstructorInfo baseCtor = baseType.GetConstructor(BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public, Type.EmptyTypes)!;
        MethodInfo endpointNameSetter = baseType.GetProperty(nameof(IConsumerDefinition.EndpointName))!.GetSetMethod(nonPublic: true)!;
        MethodInfo concurrencySetter = baseType.GetProperty(nameof(IConsumerDefinition.ConcurrentMessageLimit))!.GetSetMethod(nonPublic: true)!;
        ConstructorInfo nullableIntCtor = typeof(int?).GetConstructor([typeof(int)])!;

        foreach (DynamicDefinitionSpec spec in definitions)
        {
            TypeBuilder typeBuilder = moduleBuilder.DefineType(
                spec.TypeName,
                TypeAttributes.Public | TypeAttributes.Sealed | TypeAttributes.Class,
                baseType);

            ConstructorBuilder ctor = typeBuilder.DefineConstructor(
                MethodAttributes.Public,
                CallingConventions.Standard,
                spec.HasPublicParameterlessCtor ? Type.EmptyTypes : [typeof(string)]);
            ILGenerator il = ctor.GetILGenerator();
            il.Emit(OpCodes.Ldarg_0);
            il.Emit(OpCodes.Call, baseCtor);

            if (spec.EndpointName is not null)
            {
                il.Emit(OpCodes.Ldarg_0);
                il.Emit(OpCodes.Ldstr, spec.EndpointName);
                il.Emit(OpCodes.Call, endpointNameSetter);
            }

            if (spec.ConcurrentMessageLimit is { } limit)
            {
                il.Emit(OpCodes.Ldarg_0);
                il.Emit(OpCodes.Ldc_I4, limit);
                il.Emit(OpCodes.Newobj, nullableIntCtor);
                il.Emit(OpCodes.Call, concurrencySetter);
            }

            il.Emit(OpCodes.Ret);
            typeBuilder.CreateType();
        }

        return asmBuilder;
    }

    private sealed record DynamicDefinitionSpec(
        string TypeName,
        bool HasPublicParameterlessCtor,
        string? EndpointName = null,
        int? ConcurrentMessageLimit = null);

    public sealed class DefTestMessage;

    public sealed class DefTestOverrideMessage;

    private sealed class DefTestOtherMessage;

    private sealed class DefTestGlobalFilter : IConsumeFilter
    {
        public Task InvokeAsync(
            ConsumeContext context,
            Func<ConsumeContext, CancellationToken, Task> next,
            CancellationToken cancellationToken = default) =>
            next(context, cancellationToken);
    }

    private sealed class DefTestEndpointFilter : IConsumeFilter
    {
        public Task InvokeAsync(
            ConsumeContext context,
            Func<ConsumeContext, CancellationToken, Task> next,
            CancellationToken cancellationToken = default) =>
            next(context, cancellationToken);
    }

    private sealed class DefTestExplicitFilter : IConsumeFilter
    {
        public Task InvokeAsync(
            ConsumeContext context,
            Func<ConsumeContext, CancellationToken, Task> next,
            CancellationToken cancellationToken = default) =>
            next(context, cancellationToken);
    }

    public sealed class DefTestOrderConsumer : IConsumer<DefTestMessage>
    {
        public Task ConsumeAsync(ConsumeContext<DefTestMessage> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    public sealed class DefTestOverrideConsumer : IConsumer<DefTestOverrideMessage>
    {
        public Task ConsumeAsync(ConsumeContext<DefTestOverrideMessage> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class DefTestOtherConsumer : IConsumer<DefTestOtherMessage>
    {
        public Task ConsumeAsync(ConsumeContext<DefTestOtherMessage> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class DefTestOrderConsumerDefinition : ConsumerDefinition<DefTestOrderConsumer>
    {
        public DefTestOrderConsumerDefinition()
        {
            EndpointName = "def-orders";
            ConcurrentMessageLimit = 4;
        }

        protected override void ConfigureConsumer(IReceiveEndpointConfigurator endpointConfigurator)
        {
            endpointConfigurator.UseImmediateRetry(static r => r.Immediate(3));
            endpointConfigurator.UseDelayedRedelivery(static d => d.Intervals(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(15)));
            endpointConfigurator.UseKillSwitch(static k => k.SetActivationThreshold(7));
            endpointConfigurator.UseCircuitBreaker(static cb => cb.ActiveThreshold = 6);
            endpointConfigurator.UseRateLimit(static rl => rl.FixedWindow(12, TimeSpan.FromSeconds(30)));
            endpointConfigurator.AddConsumeFilter<DefTestEndpointFilter>();
        }
    }

    private sealed class DefTestOrderOverrideDefinition : ConsumerDefinition<DefTestOverrideConsumer>
    {
        public DefTestOrderOverrideDefinition()
        {
            EndpointName = "def-orders-override";
            ConcurrentMessageLimit = 12;
        }
    }

    private sealed class MismatchedTargetDefinition : ConsumerDefinition<DefTestOtherConsumer>
    {
        public MismatchedTargetDefinition()
        {
            EndpointName = "other-orders";
        }
    }
}
