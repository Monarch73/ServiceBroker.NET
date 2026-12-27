extern alias ClientAsm;

using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Security;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Security;
using ConsumeClientFrame = ClientAsm::ServiceBroker.Net.Protocol.V1.ConsumeClientFrame;
using ConsumeServerFrame = ClientAsm::ServiceBroker.Net.Protocol.V1.ConsumeServerFrame;

namespace ServiceBroker.Net.Tests.Unit;

[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ClientCredentialsAndAuthResilienceTests
{
    private const string FakeApiKey = "sk-live-super-secret-value-12345";
    private const string FakeJwt = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjMifQ.signature123";

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task StaticApiKeyCredentialsProvider_ApplyCredentialsAsync_SetsApiKeyHeader()
    {
        var provider = new StaticApiKeyCredentialsProvider(FakeApiKey);
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        await provider.ApplyCredentialsAsync(headers, TestContext.CancellationToken);

        Assert.AreEqual(1, headers.Count);
        Assert.AreEqual(FakeApiKey, headers[BrokerSecurityHeaders.ApiKeyHeaderName]);
    }

    [TestMethod]
    [DataRow(null)]
    [DataRow("")]
    [DataRow("   ")]
    [DataRow("\t\r\n")]
    public void StaticApiKeyCredentialsProvider_Constructor_RejectsNullOrWhitespace(string? invalidKey)
    {
        Assert.Throws<ArgumentException>(() => new StaticApiKeyCredentialsProvider(invalidKey!));
    }

    [TestMethod]
    public async Task DelegateBearerTokenCredentialsProvider_InvokesDelegatePerCallAndFormatsBearer()
    {
        int calls = 0;
        var provider = new DelegateBearerTokenCredentialsProvider(_ =>
        {
            calls++;
            return ValueTask.FromResult($"  token-v{calls}  ");
        });

        var firstHeaders = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        var secondHeaders = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        await provider.ApplyCredentialsAsync(firstHeaders, TestContext.CancellationToken);
        await provider.ApplyCredentialsAsync(secondHeaders, TestContext.CancellationToken);

        Assert.AreEqual(2, calls);
        Assert.AreEqual("Bearer token-v1", firstHeaders[BrokerSecurityHeaders.AuthorizationHeaderName]);
        Assert.AreEqual("Bearer token-v2", secondHeaders[BrokerSecurityHeaders.AuthorizationHeaderName]);
    }

    [TestMethod]
    [DataRow("Bearer tok-1", "Bearer tok-1")]
    [DataRow("bearer tok-2", "Bearer tok-2")]
    [DataRow("  BEARER   tok-3  ", "Bearer tok-3")]
    public async Task DelegateBearerTokenCredentialsProvider_DoesNotDuplicateBearerPrefix(string rawToken, string expected)
    {
        var provider = new DelegateBearerTokenCredentialsProvider(_ => ValueTask.FromResult(rawToken));
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        await provider.ApplyCredentialsAsync(headers, TestContext.CancellationToken);

        Assert.AreEqual(expected, headers[BrokerSecurityHeaders.AuthorizationHeaderName]);
    }

    [TestMethod]
    [DataRow("")]
    [DataRow("   ")]
    [DataRow("Bearer   ")]
    [DataRow("  bearer\t ")]
    public async Task DelegateBearerTokenCredentialsProvider_EmptyOrWhitespaceToken_ThrowsAuthenticationException(string rawToken)
    {
        var provider = new DelegateBearerTokenCredentialsProvider(_ => ValueTask.FromResult(rawToken));
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        var ex = await Assert.ThrowsExactlyAsync<BrokerAuthenticationException>(() =>
            provider.ApplyCredentialsAsync(headers, TestContext.CancellationToken).AsTask());

        Assert.IsFalse(string.IsNullOrWhiteSpace(ex.Message));
        Assert.AreEqual(0, headers.Count);
    }

    [TestMethod]
    public void ServiceBrokerClientOptions_FluentBuilders_ConfigureCredentialsAndCertificate()
    {
        using X509Certificate2 cert = CreateSelfSignedCertificate();
        var customProvider = new StaticApiKeyCredentialsProvider("custom-key");

        var options = new ServiceBrokerClientOptions()
            .UseApiKey("key-1")
            .UseBearerTokenProvider(_ => ValueTask.FromResult("tok-1"))
            .UseCredentialsProvider(customProvider)
            .UseClientCertificate(cert);

        Assert.AreSame(customProvider, options.CredentialsProvider);
        Assert.AreSame(cert, options.ClientCertificate);
        Assert.IsFalse(options.AllowInsecureCredentials);
        Assert.ThrowsExactly<ArgumentNullException>(() => new ServiceBrokerClientOptions().UseCredentialsProvider(null!));
        Assert.ThrowsExactly<ArgumentNullException>(() => new ServiceBrokerClientOptions().UseClientCertificate(null!));
        Assert.ThrowsExactly<ArgumentNullException>(() => new ServiceBrokerClientOptions().UseBearerTokenProvider(null!));
    }

    [TestMethod]
    public void ClientConfigurationValidator_HttpWithCredentialsAndDisallowInsecure_Throws()
    {
        var options = new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri("http://localhost:5001"),
        }.UseApiKey(FakeApiKey);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ClientConfigurationValidator.ValidateOptions(options));
    }

    [TestMethod]
    public void ClientConfigurationValidator_HttpWithCredentialsAndAllowInsecure_Succeeds()
    {
        var options = new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri("http://localhost:5001"),
            AllowInsecureCredentials = true,
        }.UseApiKey(FakeApiKey);

        ClientConfigurationValidator.ValidateOptions(options);
    }

    [TestMethod]
    public void ClientConfigurationValidator_DiCredentialsProviderOnHttpWithoutAllowInsecure_Throws()
    {
        var services = new ServiceCollection();

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            services.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(opt => opt.ServiceAddress = new Uri("http://localhost:5001"));
                cfg.UseCredentialsProvider<DummyDiCredentialsProvider>();
            }));
    }

    [TestMethod]
    public void ClientConfigurationValidator_ClientCertificateOnHttp_Throws()
    {
        using X509Certificate2 cert = CreateSelfSignedCertificate();
        var options = new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri("http://localhost:5001"),
        }.UseClientCertificate(cert);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ClientConfigurationValidator.ValidateOptions(options));
    }

    [TestMethod]
    public void ClientConfigurationValidator_ClientCertificateWithoutPrivateKey_Throws()
    {
        using X509Certificate2 certWithKey = CreateSelfSignedCertificate();
        using X509Certificate2 publicOnlyCert = X509CertificateLoader.LoadCertificate(certWithKey.Export(X509ContentType.Cert));

        Assert.IsFalse(publicOnlyCert.HasPrivateKey);

        var options = new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri("https://localhost:5001"),
        }.UseClientCertificate(publicOnlyCert);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ClientConfigurationValidator.ValidateOptions(options));
    }

    [TestMethod]
    public void ClientConfigurationValidator_ClientCertificateOnHttpsWithPrivateKey_Succeeds()
    {
        using X509Certificate2 cert = CreateSelfSignedCertificate();
        var options = new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri("https://localhost:5001"),
        }.UseClientCertificate(cert);

        ClientConfigurationValidator.ValidateOptions(options);
    }

    [TestMethod]
    public void AddServiceBrokerClient_UseCredentialsProvider_RegistersSingletonAndBuildsCleanly()
    {
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = new Uri("https://localhost:5001");
                opt.ApplicationName = "wave4-di-test";
                opt.UseApiKey("fallback-key");
            });
            cfg.UseCredentialsProvider<DummyDiCredentialsProvider>();
        });

        using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        IClientCredentialsProvider first = provider.GetRequiredService<IClientCredentialsProvider>();
        IClientCredentialsProvider second = provider.GetRequiredService<IClientCredentialsProvider>();

        Assert.IsInstanceOfType<DummyDiCredentialsProvider>(first);
        Assert.AreSame(first, second);
        _ = provider.GetRequiredService<IBrokerGrpcTransport>();
    }

    [TestMethod]
    public void GrpcBrokerTransport_BuildChannelOptions_ConfiguresSecureAndInsecureCredentials()
    {
        var httpsOptions = new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri("https://localhost:5001"),
        }.UseApiKey(FakeApiKey);

        GrpcChannelOptions httpsChannel = GrpcBrokerTransport.BuildChannelOptions(httpsOptions);
        Assert.IsNotNull(httpsChannel.Credentials);
        Assert.IsFalse(httpsChannel.UnsafeUseInsecureChannelCallCredentials);

        var insecureAllowedOptions = new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri("http://localhost:5001"),
            AllowInsecureCredentials = true,
        }.UseApiKey(FakeApiKey);

        GrpcChannelOptions insecureChannel = GrpcBrokerTransport.BuildChannelOptions(insecureAllowedOptions);
        Assert.IsNotNull(insecureChannel.Credentials);
        Assert.IsTrue(insecureChannel.UnsafeUseInsecureChannelCallCredentials);

        var insecureDisallowedOptions = new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri("http://localhost:5001"),
            AllowInsecureCredentials = false,
        }.UseApiKey(FakeApiKey);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            GrpcBrokerTransport.BuildChannelOptions(insecureDisallowedOptions));
    }

    [TestMethod]
    public async Task GrpcBrokerTransport_ApplyCallCredentialsAsync_LowercasesHeaderKeys()
    {
        var provider = new MixedCaseCredentialsProvider();
        var metadata = new Metadata();

        await GrpcBrokerTransport.ApplyCallCredentialsAsync(provider, metadata, TestContext.CancellationToken);

        Assert.AreEqual(2, metadata.Count);
        Assert.AreEqual("value-1", metadata.GetValue("x-sb-api-key"));
        Assert.AreEqual("Bearer tok-abc", metadata.GetValue("authorization"));
    }

    [TestMethod]
    public void GrpcBrokerTransport_BuildChannelOptions_PreservesConfigureGrpcChannelPrecedence()
    {
        using X509Certificate2 cert = CreateSelfSignedCertificate();

        // 1. Custom Credentials set by callback are preserved.
        ChannelCredentials customCredentials = ChannelCredentials.Insecure;
        var credentialsOptions = new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri("https://localhost:5001"),
            ConfigureGrpcChannel = ch => ch.Credentials = customCredentials,
        }.UseApiKey(FakeApiKey);

        GrpcChannelOptions withCustomCreds = GrpcBrokerTransport.BuildChannelOptions(credentialsOptions);
        Assert.AreSame(customCredentials, withCustomCreds.Credentials);

        // 2. Custom SocketsHttpHandler receives ClientCertificate without duplication.
        using var customSocketsHandler = new SocketsHttpHandler { EnableMultipleHttp2Connections = false };
        var socketsOptions = new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri("https://localhost:5001"),
            ClientCertificate = cert,
            ConfigureGrpcChannel = ch => ch.HttpHandler = customSocketsHandler,
        };

        GrpcChannelOptions withSockets = GrpcBrokerTransport.BuildChannelOptions(socketsOptions);
        Assert.AreSame(customSocketsHandler, withSockets.HttpHandler);
        Assert.IsFalse(customSocketsHandler.EnableMultipleHttp2Connections);
        Assert.IsNotNull(customSocketsHandler.SslOptions.ClientCertificates);
        Assert.AreEqual(1, customSocketsHandler.SslOptions.ClientCertificates.Count);

        // Pre-populated cert is not added twice.
        GrpcChannelOptions withSocketsAgain = GrpcBrokerTransport.BuildChannelOptions(socketsOptions);
        Assert.AreSame(customSocketsHandler, withSocketsAgain.HttpHandler);
        Assert.AreEqual(1, customSocketsHandler.SslOptions.ClientCertificates.Count);

        // 3. Non-SocketsHttpHandler is left untouched.
        using var nonSocketsHandler = new StubHttpMessageHandler();
        var nonSocketsOptions = new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri("https://localhost:5001"),
            ClientCertificate = cert,
            ConfigureGrpcChannel = ch => ch.HttpHandler = nonSocketsHandler,
        };

        GrpcChannelOptions withNonSockets = GrpcBrokerTransport.BuildChannelOptions(nonSocketsOptions);
        Assert.AreSame(nonSocketsHandler, withNonSockets.HttpHandler);
        Assert.IsNull(withNonSockets.HttpClient);

        // 4. Custom HttpClient is left untouched.
        using var customHttpClient = new HttpClient(new StubHttpMessageHandler());
        var httpClientOptions = new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri("https://localhost:5001"),
            ClientCertificate = cert,
            ConfigureGrpcChannel = ch => ch.HttpClient = customHttpClient,
        };

        GrpcChannelOptions withHttpClient = GrpcBrokerTransport.BuildChannelOptions(httpClientOptions);
        Assert.AreSame(customHttpClient, withHttpClient.HttpClient);
        Assert.IsNull(withHttpClient.HttpHandler);

        // 5. Default SocketsHttpHandler gets ClientCertificate, and transport disposal does NOT dispose caller's cert.
        var defaultOptions = new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri("https://localhost:5001"),
            ClientCertificate = cert,
        };

        using (var transport = new GrpcBrokerTransport(defaultOptions, TimeProvider.System))
        {
            // Verify channel creation attaches cert via BuildChannelOptions.
            GrpcChannelOptions builtDefault = GrpcBrokerTransport.BuildChannelOptions(defaultOptions);
            Assert.IsInstanceOfType<SocketsHttpHandler>(builtDefault.HttpHandler);
            var defaultSockets = (SocketsHttpHandler)builtDefault.HttpHandler;
            Assert.IsNotNull(defaultSockets.SslOptions.ClientCertificates);
            Assert.AreEqual(1, defaultSockets.SslOptions.ClientCertificates.Count);
            defaultSockets.Dispose();
        }

        // Caller-owned cert remains valid after transport & handler disposal.
        Assert.IsTrue(cert.HasPrivateKey);
        Assert.IsFalse(string.IsNullOrEmpty(cert.Thumbprint));
    }

    [TestMethod]
    public void GrpcRpcExceptionMapper_Translate_MapsStatusCodesAndScrubsSecrets()
    {
        var unauthEx = new RpcException(new Status(StatusCode.Unauthenticated, $"Invalid x-sb-api-key: {FakeApiKey}"));
        Exception mappedUnauth = GrpcRpcExceptionMapper.Translate(unauthEx, "Send failed");
        Assert.IsInstanceOfType<BrokerAuthenticationException>(mappedUnauth);
        Assert.IsFalse(mappedUnauth.Message.Contains(FakeApiKey, StringComparison.Ordinal));
        Assert.IsTrue(mappedUnauth.Message.Contains(SensitiveDataRedactor.RedactedPlaceholder, StringComparison.Ordinal));

        var deniedEx = new RpcException(new Status(StatusCode.PermissionDenied, $"Bearer {FakeJwt}"));
        Exception mappedDenied = GrpcRpcExceptionMapper.Translate(deniedEx, "Consume failed");
        Assert.IsInstanceOfType<BrokerAuthorizationException>(mappedDenied);
        Assert.IsFalse(mappedDenied.Message.Contains(FakeJwt, StringComparison.Ordinal));
        Assert.IsTrue(mappedDenied.Message.Contains(SensitiveDataRedactor.RedactedPlaceholder, StringComparison.Ordinal));

        var unavailableEx = new RpcException(new Status(StatusCode.Unavailable, "connection refused"));
        Assert.IsInstanceOfType<BrokerUnavailableException>(GrpcRpcExceptionMapper.Translate(unavailableEx, "RPC"));

        var deadlineEx = new RpcException(new Status(StatusCode.DeadlineExceeded, "timed out"));
        Assert.IsInstanceOfType<BrokerUnavailableException>(GrpcRpcExceptionMapper.Translate(deadlineEx, "RPC"));

        var invalidArgEx = new RpcException(new Status(StatusCode.InvalidArgument, "bad endpoint"));
        Assert.IsInstanceOfType<ServiceBrokerConfigurationException>(GrpcRpcExceptionMapper.Translate(invalidArgEx, "RPC"));

        var otherEx = new RpcException(new Status(StatusCode.Internal, "boom"));
        Exception mappedOther = GrpcRpcExceptionMapper.Translate(otherEx, "RPC");
        Assert.IsInstanceOfType<BrokerUnavailableException>(mappedOther);
        Assert.IsTrue(mappedOther.Message.Contains("Internal", StringComparison.Ordinal));
    }

    [TestMethod]
    public async Task GrpcBrokerConsumeStream_ReadEventsAsync_TranslatesAuthExceptionsAndHonorsCancellation()
    {
        await using var unauthStream = CreateConsumeStream(
            new ThrowingAsyncStreamReader(new RpcException(new Status(StatusCode.Unauthenticated, $"x-sb-api-key={FakeApiKey}"))));

        var unauthEx = await Assert.ThrowsExactlyAsync<BrokerAuthenticationException>(async () =>
        {
            await foreach (ConsumeServerEvent _ in unauthStream.ReadEventsAsync(TestContext.CancellationToken))
            {
            }
        });
        Assert.IsFalse(unauthEx.Message.Contains(FakeApiKey, StringComparison.Ordinal));

        await using var deniedStream = CreateConsumeStream(
            new ThrowingAsyncStreamReader(new RpcException(new Status(StatusCode.PermissionDenied, "denied"))));

        await Assert.ThrowsExactlyAsync<BrokerAuthorizationException>(async () =>
        {
            await foreach (ConsumeServerEvent _ in deniedStream.ReadEventsAsync(TestContext.CancellationToken))
            {
            }
        });

        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        await using var cancelledStream = CreateConsumeStream(
            new ThrowingAsyncStreamReader(new RpcException(new Status(StatusCode.Cancelled, "cancelled"))));

        await Assert.ThrowsAsync<OperationCanceledException>(async () =>
        {
            await foreach (ConsumeServerEvent _ in cancelledStream.ReadEventsAsync(cts.Token))
            {
            }
        });
    }

    [TestMethod]
    public async Task ServiceBrokerClientHostedService_AllowInsecureCredentialsOnHttp_LogsWarningWithoutSecrets()
    {
        var loggerProvider = new RecordingLoggerProvider();
        using ILoggerFactory loggerFactory = LoggerFactory.Create(builder => builder.AddProvider(loggerProvider));

        var options = new ServiceBrokerClientOptions
        {
            ApplicationName = "insecure-warn-app",
            ServiceAddress = new Uri("http://user:super-secret-pass@localhost:5001/grpc?token=secret-query"),
            AllowInsecureCredentials = true,
        }.UseApiKey(FakeApiKey);

        var snapshot = new ClientConfigurationSnapshot(options, [], [], [], [], new Dictionary<Type, RequestClientRegistration>());
        var transport = new StubBrokerTransport();
        var stateTracker = new EndpointStreamStateTracker();
        var dispatcher = CreateUnusedDispatcher(snapshot);
        var coordinator = new DeliveryExecutionCoordinator(
            dispatcher,
            new DeliveryLeaseHeartbeater(TimeProvider.System),
            options.DeliveryLeaseHeartbeatInterval,
            NullLogger<DeliveryExecutionCoordinator>.Instance);

        using var hostedService = new ServiceBrokerClientHostedService(
            snapshot,
            transport,
            coordinator,
            stateTracker,
            loggerFactory,
            TimeProvider.System);

        await hostedService.StartAsync(TestContext.CancellationToken);
        await hostedService.StopAsync(TestContext.CancellationToken);

        RecordedLogEntry warning = loggerProvider.Entries.Single(static e => e.EventId.Id == 1012);
        Assert.AreEqual(LogLevel.Warning, warning.Level);
        Assert.IsFalse(warning.Message.Contains("super-secret-pass", StringComparison.Ordinal));
        Assert.IsFalse(warning.Message.Contains("secret-query", StringComparison.Ordinal));
        Assert.IsFalse(warning.Message.Contains(FakeApiKey, StringComparison.Ordinal));
    }

    [TestMethod]
    public async Task ConsumeStreamWorker_AuthenticationFailure_LogsErrorAndUsesNormalBackoff()
    {
        var logger = new RecordingLogger();
        var fakeTime = new RecordingDelayTimeProvider();
        var stateTracker = new EndpointStreamStateTracker();
        var endpoint = CreateTestEndpoint("auth-endpoint");
        var snapshot = new ClientConfigurationSnapshot(new ServiceBrokerClientOptions(), [endpoint], [], [], [], new Dictionary<Type, RequestClientRegistration>());
        var coordinator = new DeliveryExecutionCoordinator(
            CreateUnusedDispatcher(snapshot),
            new DeliveryLeaseHeartbeater(TimeProvider.System),
            TimeSpan.FromSeconds(10),
            NullLogger<DeliveryExecutionCoordinator>.Instance);

        var transport = new ScriptedBrokerTransport(
            onOpenStream: _ => throw new BrokerAuthenticationException($"Rejected x-sb-api-key: {FakeApiKey}"));

        TimeSpan minDelay = TimeSpan.FromMilliseconds(100);
        TimeSpan maxDelay = TimeSpan.FromSeconds(30);
        var worker = new ConsumeStreamWorker(
            endpoint,
            transport,
            coordinator,
            stateTracker,
            minDelay,
            maxDelay,
            fakeTime,
            logger);

        await worker.ConnectInitialAsync(CancellationToken.None, TestContext.CancellationToken);
        Assert.AreEqual(EndpointStreamState.Reconnecting, stateTracker.GetEndpointState("auth-endpoint"));

        using var stopCts = new CancellationTokenSource();
        worker.StartSupervisor(stopCts.Token, CancellationToken.None);

        TimeSpan firstDelay = await fakeTime.WaitForFirstDelayAsync(TestContext.CancellationToken);
        await stopCts.CancelAsync();
        await worker.AwaitPumpExitAsync();
        await worker.FinalizeAsync();

        Assert.AreEqual(minDelay, firstDelay);
        Assert.IsTrue(firstDelay < maxDelay);

        RecordedLogEntry errorLog = logger.Entries.First(static e => e.Level == LogLevel.Error);
        Assert.AreEqual(4006, errorLog.EventId.Id);
        Assert.IsFalse(errorLog.Message.Contains(FakeApiKey, StringComparison.Ordinal));
        Assert.IsTrue(errorLog.Message.Contains(SensitiveDataRedactor.RedactedPlaceholder, StringComparison.Ordinal));
    }

    [TestMethod]
    public async Task ConsumeStreamWorker_AuthorizationFailure_LogsErrorAndCapsDelayAtMax()
    {
        var logger = new RecordingLogger();
        var fakeTime = new RecordingDelayTimeProvider();
        var stateTracker = new EndpointStreamStateTracker();
        var endpoint = CreateTestEndpoint("authz-endpoint");
        var snapshot = new ClientConfigurationSnapshot(new ServiceBrokerClientOptions(), [endpoint], [], [], [], new Dictionary<Type, RequestClientRegistration>());
        var coordinator = new DeliveryExecutionCoordinator(
            CreateUnusedDispatcher(snapshot),
            new DeliveryLeaseHeartbeater(TimeProvider.System),
            TimeSpan.FromSeconds(10),
            NullLogger<DeliveryExecutionCoordinator>.Instance);

        var transport = new ScriptedBrokerTransport(
            onOpenStream: _ => Task.FromResult<IBrokerConsumeStream>(
                new ScriptedConsumeStream(new BrokerAuthorizationException($"Denied Bearer {FakeJwt}"))));

        TimeSpan minDelay = TimeSpan.FromMilliseconds(100);
        TimeSpan maxDelay = TimeSpan.FromSeconds(30);
        var worker = new ConsumeStreamWorker(
            endpoint,
            transport,
            coordinator,
            stateTracker,
            minDelay,
            maxDelay,
            fakeTime,
            logger);

        await worker.ConnectInitialAsync(CancellationToken.None, TestContext.CancellationToken);
        Assert.AreEqual(EndpointStreamState.Connected, stateTracker.GetEndpointState("authz-endpoint"));

        using var stopCts = new CancellationTokenSource();
        worker.StartSupervisor(stopCts.Token, CancellationToken.None);

        TimeSpan firstDelay = await fakeTime.WaitForFirstDelayAsync(TestContext.CancellationToken);
        await stopCts.CancelAsync();
        await worker.AwaitPumpExitAsync();
        await worker.FinalizeAsync();

        Assert.AreEqual(maxDelay, firstDelay);

        RecordedLogEntry errorLog = logger.Entries.First(static e => e.Level == LogLevel.Error);
        Assert.AreEqual(4007, errorLog.EventId.Id);
        Assert.IsFalse(errorLog.Message.Contains(FakeJwt, StringComparison.Ordinal));
        Assert.IsTrue(errorLog.Message.Contains(SensitiveDataRedactor.RedactedPlaceholder, StringComparison.Ordinal));
    }

    [TestMethod]
    public async Task ConsumeStreamWorker_AuthorizationFailureOnInitialConnect_ThenAuthenticationFailure_ResetsBackoff()
    {
        var logger = new RecordingLogger();
        var fakeTime = new RecordingDelayTimeProvider();
        var stateTracker = new EndpointStreamStateTracker();
        var endpoint = CreateTestEndpoint("authz-reset-endpoint");
        var snapshot = new ClientConfigurationSnapshot(new ServiceBrokerClientOptions(), [endpoint], [], [], [], new Dictionary<Type, RequestClientRegistration>());
        var coordinator = new DeliveryExecutionCoordinator(
            CreateUnusedDispatcher(snapshot),
            new DeliveryLeaseHeartbeater(TimeProvider.System),
            TimeSpan.FromSeconds(10),
            NullLogger<DeliveryExecutionCoordinator>.Instance);

        int openCall = 0;
        var transport = new ScriptedBrokerTransport(
            onOpenStream: _ =>
            {
                int current = Interlocked.Increment(ref openCall);
                if (current == 1)
                {
                    throw new BrokerAuthorizationException("Denied initially");
                }

                throw new BrokerAuthenticationException("Expired token on retry");
            });

        TimeSpan minDelay = TimeSpan.FromMilliseconds(100);
        TimeSpan maxDelay = TimeSpan.FromSeconds(30);
        var worker = new ConsumeStreamWorker(
            endpoint,
            transport,
            coordinator,
            stateTracker,
            minDelay,
            maxDelay,
            fakeTime,
            logger);

        await worker.ConnectInitialAsync(CancellationToken.None, TestContext.CancellationToken);
        Assert.AreEqual(EndpointStreamState.Reconnecting, stateTracker.GetEndpointState("authz-reset-endpoint"));

        using var stopCts = new CancellationTokenSource();
        worker.StartSupervisor(stopCts.Token, CancellationToken.None);

        TimeSpan firstDelay = await fakeTime.WaitForDelayAtIndexAsync(0, TestContext.CancellationToken);
        fakeTime.ReleaseNextDelay();
        TimeSpan secondDelay = await fakeTime.WaitForDelayAtIndexAsync(1, TestContext.CancellationToken);

        await stopCts.CancelAsync();
        await worker.AwaitPumpExitAsync();
        await worker.FinalizeAsync();

        Assert.AreEqual(maxDelay, firstDelay);
        Assert.IsTrue(secondDelay >= minDelay && secondDelay <= TimeSpan.FromMilliseconds(200),
            $"Expected second delay to reset to normal backoff (100-200ms) after BrokerAuthenticationException, got {secondDelay}.");
    }

    private static X509Certificate2 CreateSelfSignedCertificate()
    {
        using var rsa = RSA.Create(2048);
        var request = new CertificateRequest("CN=wave4-client-test", rsa, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        return request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(30));
    }

    private static GrpcBrokerConsumeStream CreateConsumeStream(IAsyncStreamReader<ConsumeServerFrame> reader)
    {
        var call = new AsyncDuplexStreamingCall<ConsumeClientFrame, ConsumeServerFrame>(
            new NoOpClientStreamWriter(),
            reader,
            Task.FromResult(new Metadata()),
            static () => Status.DefaultSuccess,
            static () => [],
            static () => { });
        return new GrpcBrokerConsumeStream(call, "test-host");
    }

    private static ClientEndpointRegistration CreateTestEndpoint(string name) =>
        new(
            name,
            ConcurrencyLimit: 1,
            ReceiveBatchSize: 1,
            ReceiveWaitTimeout: TimeSpan.FromSeconds(5),
            EnableNativePoisonMessageHandling: false,
            PoisonRollbackThreshold: 4,
            UnhandledMessagePolicy: UnhandledMessagePolicy.MoveToDeadLetter,
            ExpiredMessagePolicy: ExpiredMessagePolicy.MoveToDeadLetter,
            ConsumerBindings: [],
            EndpointConsumeFilterTypes: [],
            ImmediateRetryPolicy: RetryPolicyDefinition.Disabled,
            DelayedRedeliveryPolicy: RetryPolicyDefinition.Disabled);

    private static MessageDispatcher CreateUnusedDispatcher(ClientConfigurationSnapshot snapshot)
    {
        var services = new ServiceCollection().BuildServiceProvider();
        var registry = new MessageTypeRegistry(new DefaultMessageTypeNameFormatter());
        return new MessageDispatcher(
            services.GetRequiredService<IServiceScopeFactory>(),
            snapshot,
            registry,
            new SystemTextJsonMessageSerializer(),
            new MessageUpcasterPipeline([]),
            NullLogger<MessageDispatcher>.Instance);
    }

    private sealed class DummyDiCredentialsProvider : IClientCredentialsProvider
    {
        public ValueTask ApplyCredentialsAsync(
            IDictionary<string, string> headers,
            CancellationToken cancellationToken = default)
        {
            headers[BrokerSecurityHeaders.ApiKeyHeaderName] = "di-key";
            return ValueTask.CompletedTask;
        }
    }

    private sealed class MixedCaseCredentialsProvider : IClientCredentialsProvider
    {
        public ValueTask ApplyCredentialsAsync(
            IDictionary<string, string> headers,
            CancellationToken cancellationToken = default)
        {
            headers["  X-Sb-Api-Key  "] = "value-1";
            headers["Authorization"] = "Bearer tok-abc";
            headers["   "] = "ignored";
            return ValueTask.CompletedTask;
        }
    }

    private sealed class StubHttpMessageHandler : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(new HttpResponseMessage(System.Net.HttpStatusCode.OK));
    }

    private sealed class ThrowingAsyncStreamReader(Exception exception) : IAsyncStreamReader<ConsumeServerFrame>
    {
        public ConsumeServerFrame Current => null!;

        public Task<bool> MoveNext(CancellationToken cancellationToken) => Task.FromException<bool>(exception);
    }

    private sealed class NoOpClientStreamWriter : IClientStreamWriter<ConsumeClientFrame>
    {
        public WriteOptions? WriteOptions { get; set; }

        public Task CompleteAsync() => Task.CompletedTask;

        public Task WriteAsync(ConsumeClientFrame message) => Task.CompletedTask;
    }

    private sealed class StubBrokerTransport : IBrokerGrpcTransport
    {
        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) =>
            Task.FromResult(0);

        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task<ScheduledTransportResult> ScheduleMessageAsync(ScheduledTransportMessage message, CancellationToken cancellationToken) =>
            Task.FromResult(new ScheduledTransportResult(message.TokenId, Guid.Empty, message.ScheduledEnqueueTimeUtc));

        public Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken) =>
            Task.FromResult(false);
        public Task<RecurringScheduleTransportHandle> UpsertRecurringScheduleAsync(RecurringScheduleTransportRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> PauseRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> ResumeRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportTriggerResult> TriggerRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();

        public Task<BrokerRequestTransportResponse> RequestAsync(
            string? destinationEndpoint,
            Guid requestMessageId,
            ReadOnlyMemory<byte> requestEnvelopeJsonUtf8,
            TimeSpan timeout,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            throw new NotSupportedException();

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class ScriptedBrokerTransport(
        Func<CancellationToken, Task<IBrokerConsumeStream>> onOpenStream) : IBrokerGrpcTransport
    {
        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) =>
            Task.FromResult(0);

        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task<ScheduledTransportResult> ScheduleMessageAsync(ScheduledTransportMessage message, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
        public Task<RecurringScheduleTransportHandle> UpsertRecurringScheduleAsync(RecurringScheduleTransportRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> PauseRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> ResumeRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportTriggerResult> TriggerRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();

        public Task<BrokerRequestTransportResponse> RequestAsync(
            string? destinationEndpoint,
            Guid requestMessageId,
            ReadOnlyMemory<byte> requestEnvelopeJsonUtf8,
            TimeSpan timeout,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            onOpenStream(handshakeCancellationToken);

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class ScriptedConsumeStream(Exception readException) : IBrokerConsumeStream
    {
        public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await Task.Yield();
            throw readException;
#pragma warning disable CS0162 // Unreachable yield ensures iterator method compiles cleanly.
            yield break;
#pragma warning restore CS0162
        }

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task SendDrainAsync(CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task CompleteRequestsAsync(CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed record RecordedLogEntry(LogLevel Level, EventId EventId, string Message);

    private sealed class RecordingLoggerProvider : ILoggerProvider
    {
        public ConcurrentQueue<RecordedLogEntry> Entries { get; } = new();

        public ILogger CreateLogger(string categoryName) => new RecordingLogger(Entries);

        public void Dispose()
        {
        }
    }

    private sealed class RecordingLogger(ConcurrentQueue<RecordedLogEntry>? entries = null) : ILogger
    {
        public ConcurrentQueue<RecordedLogEntry> Entries { get; } = entries ?? new ConcurrentQueue<RecordedLogEntry>();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            Entries.Enqueue(new RecordedLogEntry(logLevel, eventId, formatter(state, exception)));
        }
    }

    private sealed class RecordingDelayTimeProvider : TimeProvider
    {
        private readonly Lock _gate = new();
        private readonly List<(TimeSpan DueTime, TaskCompletionSource<TimeSpan> Waiter, ManualTimer Timer)> _timers = [];
        private readonly List<TaskCompletionSource<TimeSpan>> _indexWaiters = [];

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new ManualTimer(callback, state);
            lock (_gate)
            {
                int index = _timers.Count;
                var waiter = new TaskCompletionSource<TimeSpan>(TaskCreationOptions.RunContinuationsAsynchronously);
                _timers.Add((dueTime, waiter, timer));
                while (_indexWaiters.Count <= index)
                {
                    _indexWaiters.Add(new TaskCompletionSource<TimeSpan>(TaskCreationOptions.RunContinuationsAsynchronously));
                }

                _indexWaiters[index].TrySetResult(dueTime);
            }

            return timer;
        }

        public Task<TimeSpan> WaitForFirstDelayAsync(CancellationToken cancellationToken) =>
            WaitForDelayAtIndexAsync(0, cancellationToken);

        public Task<TimeSpan> WaitForDelayAtIndexAsync(int index, CancellationToken cancellationToken)
        {
            TaskCompletionSource<TimeSpan> tcs;
            lock (_gate)
            {
                while (_indexWaiters.Count <= index)
                {
                    _indexWaiters.Add(new TaskCompletionSource<TimeSpan>(TaskCreationOptions.RunContinuationsAsynchronously));
                }

                tcs = _indexWaiters[index];
            }

            return tcs.Task.WaitAsync(cancellationToken);
        }

        public void ReleaseNextDelay()
        {
            ManualTimer? timerToFire = null;
            lock (_gate)
            {
                foreach ((_, TaskCompletionSource<TimeSpan> waiter, ManualTimer timer) in _timers)
                {
                    if (!waiter.Task.IsCompleted)
                    {
                        waiter.TrySetResult(TimeSpan.Zero);
                        timerToFire = timer;
                        break;
                    }
                }
            }

            timerToFire?.Fire();
        }

        private sealed class ManualTimer(TimerCallback callback, object? state) : ITimer
        {
            private int _disposed;

            public void Fire()
            {
                if (Volatile.Read(ref _disposed) == 0)
                {
                    callback(state);
                }
            }

            public bool Change(TimeSpan dueTime, TimeSpan period) => true;

            public void Dispose() => Interlocked.Exchange(ref _disposed, 1);

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }
}
