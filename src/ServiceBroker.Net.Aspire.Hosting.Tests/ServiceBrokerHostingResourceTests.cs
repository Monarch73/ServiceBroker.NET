using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Internal;
using Microsoft.Extensions.Configuration;

namespace ServiceBroker.Net.Aspire.Hosting.Tests;

[TestClass]
[TestCategory("Unit")]
public sealed class ServiceBrokerHostingResourceTests
{
    [TestMethod]
    public async Task AddServiceBroker_DefaultConfiguration_ConfiguresImageEndpointsHealthWaitAndOtlp()
    {
        IDistributedApplicationBuilder builder = CreateBuilder();
        IResourceBuilder<SqlServerDatabaseResource> db = builder.AddSqlServer("sql").AddDatabase("OrdersDb");

        IResourceBuilder<ServiceBrokerResource> broker = builder.AddServiceBroker("servicebroker", db);
        ServiceBrokerResource resource = broker.Resource;

        Assert.IsTrue(resource.TryGetLastAnnotation(out ContainerImageAnnotation? imageAnnotation));
        Assert.AreEqual(ServiceBrokerContainerImageTags.Registry, imageAnnotation.Registry);
        Assert.AreEqual(ServiceBrokerContainerImageTags.Image, imageAnnotation.Image);
        Assert.AreEqual(ServiceBrokerContainerImageTags.DefaultTag, imageAnnotation.Tag);

        EndpointAnnotation[] endpoints = resource.Annotations.OfType<EndpointAnnotation>().ToArray();
        EndpointAnnotation httpEndpoint = endpoints.Single(static e => e.Name == ServiceBrokerResource.HttpEndpointName);
        EndpointAnnotation grpcEndpoint = endpoints.Single(static e => e.Name == ServiceBrokerResource.GrpcEndpointName);
        Assert.AreEqual(ServiceBrokerResource.DefaultHttpPort, httpEndpoint.TargetPort);
        Assert.IsNull(httpEndpoint.Port);
        Assert.AreEqual("http", httpEndpoint.UriScheme);
        Assert.AreEqual(ServiceBrokerResource.DefaultGrpcPort, grpcEndpoint.TargetPort);
        Assert.IsNull(grpcEndpoint.Port);
        Assert.AreEqual("http", grpcEndpoint.UriScheme);

        Assert.AreEqual(ServiceBrokerResource.HttpEndpointName, resource.HttpEndpoint.EndpointName);
        Assert.AreEqual(ServiceBrokerResource.GrpcEndpointName, resource.GrpcEndpoint.EndpointName);
        StringAssert.Contains(
            resource.ConnectionStringExpression.ValueExpression,
            "{servicebroker.bindings.grpc.url}");

        List<ResourceUrlAnnotation> urls =
        [
            new() { Url = "http://localhost:5000", Endpoint = resource.HttpEndpoint },
            new() { Url = "http://localhost:5001", Endpoint = resource.GrpcEndpoint },
        ];
        ResourceUrlsCallbackContext urlContext = new(
            new DistributedApplicationExecutionContext(DistributedApplicationOperation.Run),
            resource,
            urls,
            CancellationToken.None);
        if (resource.TryGetAnnotationsOfType(out IEnumerable<ResourceUrlsCallbackAnnotation>? urlCallbacks))
        {
            foreach (ResourceUrlsCallbackAnnotation callback in urlCallbacks)
            {
                await callback.Callback(urlContext);
            }
        }

        Assert.IsTrue(urls.Any(static u => u.DisplayText == "Monitoring WebUI"));
        ResourceUrlAnnotation grpcUrl = urls.Single(static u => u.DisplayText == "gRPC Data Plane");
        Assert.AreEqual(UrlDisplayLocation.DetailsOnly, grpcUrl.DisplayLocation);

        HealthCheckAnnotation[] healthChecks = resource.Annotations.OfType<HealthCheckAnnotation>().ToArray();
        Assert.IsTrue(healthChecks.Length > 0);

        Assert.IsTrue(resource.TryGetAnnotationsOfType(out IEnumerable<WaitAnnotation>? waits));
        Assert.IsTrue(waits.Any(w => ReferenceEquals(w.Resource, db.Resource)));

        Dictionary<string, object> env = await EvaluateEnvironmentAsync(resource, DistributedApplicationOperation.Run);
        Assert.IsInstanceOfType<ConnectionStringReference>(env["ConnectionStrings__ServiceBroker"]);
        Assert.AreSame(db.Resource, ((ConnectionStringReference)env["ConnectionStrings__ServiceBroker"]).Resource);
        Assert.AreEqual("AutoCreate", env["ServiceBroker__ProvisioningMode"]);
        Assert.AreEqual("servicebroker", env["OTEL_SERVICE_NAME"]);
        Assert.IsTrue(env.ContainsKey("OTEL_EXPORTER_OTLP_ENDPOINT") || resource.Annotations.Any(static a => a.GetType().Name.Contains("Otlp", StringComparison.OrdinalIgnoreCase)));
        string? creationScript = GetCreationScript(db.Resource);
        Assert.IsNotNull(creationScript);
        StringAssert.Contains(creationScript, "OrdersDb");
        StringAssert.Contains(creationScript, "ENABLE_BROKER");
    }

    [TestMethod]
    public void AddServiceBroker_FixedPortsAndImageTag_AppliesOverrides()
    {
        IDistributedApplicationBuilder builder = CreateBuilder();
        IResourceBuilder<SqlServerDatabaseResource> db = builder.AddSqlServer("sql").AddDatabase("brokerdb", databaseName: "ServiceBroker");

        IResourceBuilder<ServiceBrokerResource> broker = builder.AddServiceBroker(
            "broker",
            db,
            imageTag: "7.0.0",
            httpPort: 15000,
            grpcPort: 15001);

        Assert.IsTrue(broker.Resource.TryGetLastAnnotation(out ContainerImageAnnotation? imageAnnotation));
        Assert.AreEqual("7.0.0", imageAnnotation.Tag);

        EndpointAnnotation[] endpoints = broker.Resource.Annotations.OfType<EndpointAnnotation>().ToArray();
        Assert.AreEqual(15000, endpoints.Single(static e => e.Name == ServiceBrokerResource.HttpEndpointName).Port);
        Assert.AreEqual(15001, endpoints.Single(static e => e.Name == ServiceBrokerResource.GrpcEndpointName).Port);
    }

    [TestMethod]
    public void AddServiceBroker_InvalidPortsOrArguments_Throws()
    {
        IDistributedApplicationBuilder builder = CreateBuilder();
        IResourceBuilder<SqlServerDatabaseResource> db = builder.AddSqlServer("sql").AddDatabase("brokerdb", databaseName: "ServiceBroker");

        Assert.ThrowsExactly<ArgumentOutOfRangeException>(() => builder.AddServiceBroker("b1", db, httpPort: 0));
        Assert.ThrowsExactly<ArgumentOutOfRangeException>(() => builder.AddServiceBroker("b2", db, httpPort: 65536));
        Assert.ThrowsExactly<ArgumentOutOfRangeException>(() => builder.AddServiceBroker("b3", db, grpcPort: -1));
        Assert.ThrowsExactly<ArgumentOutOfRangeException>(() => builder.AddServiceBroker("b4", db, grpcPort: 70000));
        Assert.ThrowsExactly<ArgumentException>(() => builder.AddServiceBroker("b5", db, httpPort: 5005, grpcPort: 5005));
        Assert.ThrowsExactly<ArgumentException>(() => builder.AddServiceBroker("b6", db, imageTag: "   "));
        Assert.ThrowsExactly<ArgumentException>(() => builder.AddServiceBroker("   ", db));
        Assert.ThrowsExactly<ArgumentNullException>(() => builder.AddServiceBroker("b7", null!));
        Assert.ThrowsExactly<ArgumentNullException>(() => ServiceBrokerResourceBuilderExtensions.AddServiceBroker(null!, "b8", db));
    }

    [TestMethod]
    public void AddServiceBroker_SpecialCharactersInDatabaseName_EscapesLiteralAndIdentifier()
    {
        const string DbName = "my'broker]db";
        string script = ServiceBrokerDatabaseScriptBuilder.BuildEnableBrokerScript(DbName);

        StringAssert.Contains(script, "DB_ID(N'my''broker]db')");
        StringAssert.Contains(script, "CREATE DATABASE [my'broker]]db];");
        StringAssert.Contains(script, "WHERE name = N'my''broker]db'");
        StringAssert.Contains(script, "ALTER DATABASE [my'broker]]db] SET ENABLE_BROKER WITH ROLLBACK IMMEDIATE;");
        Assert.IsFalse(script.Contains('\r', StringComparison.Ordinal));
        Assert.IsFalse(script.Contains("\nGO", StringComparison.OrdinalIgnoreCase));

        IDistributedApplicationBuilder builder = CreateBuilder();
        IResourceBuilder<SqlServerDatabaseResource> db = builder.AddSqlServer("sql").AddDatabase("special", databaseName: DbName);
        builder.AddServiceBroker("servicebroker", db);

        string? attachedScript = GetCreationScript(db.Resource);
        Assert.AreEqual(script, attachedScript);
    }

    [TestMethod]
    public void AddServiceBroker_ConfigureEnableBrokerScriptFalse_PreservesExistingUserScript()
    {
        const string CustomScript = "CREATE DATABASE [AppDb];\nCREATE TABLE [dbo].[Seed](Id INT PRIMARY KEY);";
        IDistributedApplicationBuilder builder = CreateBuilder();
        IResourceBuilder<SqlServerDatabaseResource> db = builder
            .AddSqlServer("sql")
            .AddDatabase("AppDb")
            .WithCreationScript(CustomScript);

        builder.AddServiceBroker("servicebroker", db, configureEnableBrokerScript: false);

        Assert.AreEqual(CustomScript, GetCreationScript(db.Resource));
    }

    [TestMethod]
    public void ServiceBrokerDatabaseScriptBuilder_InvalidDatabaseName_Throws()
    {
        Assert.ThrowsExactly<ArgumentException>(() => ServiceBrokerDatabaseScriptBuilder.BuildEnableBrokerScript(""));
        Assert.ThrowsExactly<ArgumentException>(() => ServiceBrokerDatabaseScriptBuilder.BuildEnableBrokerScript("   "));
        Assert.ThrowsExactly<ArgumentException>(() =>
            ServiceBrokerDatabaseScriptBuilder.BuildEnableBrokerScript(new string('a', ServiceBrokerDatabaseScriptBuilder.MaxSqlIdentifierLength + 1)));
    }

    [TestMethod]
    public async Task WithProvisioningModeAndManagementToggles_SetsExpectedEnvironmentVariables()
    {
        IDistributedApplicationBuilder builder = CreateBuilder();
        IResourceBuilder<SqlServerDatabaseResource> db = builder.AddSqlServer("sql").AddDatabase("brokerdb", databaseName: "ServiceBroker");

        IResourceBuilder<ServiceBrokerResource> broker = builder
            .AddServiceBroker("servicebroker", db)
            .WithProvisioningMode(ServiceBrokerProvisioningMode.ValidateOnly)
            .WithProvisioningMode("none")
            .WithManagementReadOnly(true)
            .WithPayloadInspection(true)
            .WithManagementReadOnly(false)
            .WithPayloadInspection(false);

        Dictionary<string, object> env = await EvaluateEnvironmentAsync(broker.Resource, DistributedApplicationOperation.Run);
        Assert.AreEqual("None", env["ServiceBroker__ProvisioningMode"]);
        Assert.AreEqual("false", env["ServiceBroker__Management__ReadOnlyMode"]);
        Assert.AreEqual("false", env["ServiceBroker__Management__EnablePayloadInspection"]);

        Assert.ThrowsExactly<ArgumentOutOfRangeException>(
            () => broker.WithProvisioningMode((ServiceBrokerProvisioningMode)999));
        ArgumentException invalidEx = Assert.ThrowsExactly<ArgumentException>(
            () => broker.WithProvisioningMode("UnknownMode"));
        StringAssert.Contains(invalidEx.Message, "AutoCreate");
        StringAssert.Contains(invalidEx.Message, "ValidateOnly");
        StringAssert.Contains(invalidEx.Message, "None");
    }

    [TestMethod]
    public void NativeWithImageTagAndWithImageRegistry_PreservesRepositoryPath()
    {
        IDistributedApplicationBuilder builder = CreateBuilder();
        IResourceBuilder<SqlServerDatabaseResource> db = builder.AddSqlServer("sql").AddDatabase("brokerdb", databaseName: "ServiceBroker");

        IResourceBuilder<ServiceBrokerResource> broker = builder
            .AddServiceBroker("servicebroker", db)
            .WithImageRegistry("private.registry.internal")
            .WithImageTag("9.1.0");

        Assert.IsTrue(broker.Resource.TryGetLastAnnotation(out ContainerImageAnnotation? imageAnnotation));
        Assert.AreEqual("private.registry.internal", imageAnnotation.Registry);
        Assert.AreEqual(ServiceBrokerContainerImageTags.Image, imageAnnotation.Image);
        Assert.AreEqual("9.1.0", imageAnnotation.Tag);
    }

    [TestMethod]
    public async Task WithApiKeyAuth_RunMode_HashesKeyIndexesSequentiallyAndAppliesAcl()
    {
        const string RawKeyOne = "local-dev-plaintext-key-one";
        const string RawKeyTwo = "local-dev-plaintext-key-two";
        string expectedHashOne = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(RawKeyOne)));
        string expectedHashTwo = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(RawKeyTwo)));

        IDistributedApplicationBuilder builder = CreateBuilder(new Dictionary<string, string?>
        {
            ["Parameters:api-key-1"] = RawKeyOne,
            ["Parameters:api-key-2"] = RawKeyTwo,
        });
        IResourceBuilder<SqlServerDatabaseResource> db = builder.AddSqlServer("sql").AddDatabase("brokerdb", databaseName: "ServiceBroker");
        IResourceBuilder<ParameterResource> keyOne = builder.AddParameter("api-key-1", secret: true);
        IResourceBuilder<ParameterResource> keyTwo = builder.AddParameter("api-key-2", secret: true);

        IResourceBuilder<ServiceBrokerResource> broker = builder
            .AddServiceBroker("servicebroker", db)
            .WithApiKeyAuth(keyOne, principal: "publisher", allowAllOperations: true)
            .WithApiKeyAuth(keyTwo, principal: "worker", allowAllOperations: false);

        Dictionary<string, object> env = await EvaluateEnvironmentAsync(broker.Resource, DistributedApplicationOperation.Run);

        Assert.AreEqual("ApiKey", env["ServiceBroker__Security__Grpc__Mode"]);
        Assert.AreEqual("publisher", env["ServiceBroker__Security__Grpc__ApiKeys__0__Principal"]);
        Assert.AreEqual("true", env["ServiceBroker__Security__Grpc__ApiKeys__0__Enabled"]);
        Assert.AreEqual(expectedHashOne, env["ServiceBroker__Security__Grpc__ApiKeys__0__KeySha256"]);

        Assert.AreEqual("worker", env["ServiceBroker__Security__Grpc__ApiKeys__1__Principal"]);
        Assert.AreEqual("true", env["ServiceBroker__Security__Grpc__ApiKeys__1__Enabled"]);
        Assert.AreEqual(expectedHashTwo, env["ServiceBroker__Security__Grpc__ApiKeys__1__KeySha256"]);

        Assert.IsFalse(env.Values.OfType<string>().Any(v => v.Contains(RawKeyOne, StringComparison.Ordinal)));
        Assert.IsFalse(env.Values.OfType<string>().Any(v => v.Contains(RawKeyTwo, StringComparison.Ordinal)));

        Assert.AreEqual("publisher", env["ServiceBroker__Security__Grpc__Policies__0__Principal"]);
        Assert.AreEqual("*", env["ServiceBroker__Security__Grpc__Policies__0__AllowSend__0"]);
        Assert.AreEqual("*", env["ServiceBroker__Security__Grpc__Policies__0__AllowPublish__0"]);
        Assert.AreEqual("*", env["ServiceBroker__Security__Grpc__Policies__0__AllowConsume__0"]);
        Assert.AreEqual("*", env["ServiceBroker__Security__Grpc__Policies__0__AllowRequest__0"]);
        Assert.AreEqual("*", env["ServiceBroker__Security__Grpc__Policies__0__AllowRegisterEndpoint__0"]);
        Assert.AreEqual("*", env["ServiceBroker__Security__Grpc__Policies__0__AllowScheduleSend__0"]);
        Assert.AreEqual("*", env["ServiceBroker__Security__Grpc__Policies__0__AllowSchedulePublish__0"]);
        Assert.AreEqual("true", env["ServiceBroker__Security__Grpc__Policies__0__AllowCancelSchedule"]);
        Assert.AreEqual("*", env["ServiceBroker__Security__Grpc__Policies__0__AllowManageRecurringSchedules__0"]);
        Assert.IsFalse(env.ContainsKey("ServiceBroker__Security__Grpc__Policies__1__Principal"));
    }

    [TestMethod]
    public async Task WithApiKeyAuth_EmptyParameterInRunMode_Throws()
    {
        IDistributedApplicationBuilder builder = CreateBuilder(new Dictionary<string, string?>
        {
            ["Parameters:empty-key"] = "   ",
        });
        IResourceBuilder<SqlServerDatabaseResource> db = builder.AddSqlServer("sql").AddDatabase("brokerdb", databaseName: "ServiceBroker");
        IResourceBuilder<ParameterResource> emptyKey = builder.AddParameter("empty-key", secret: true);

        IResourceBuilder<ServiceBrokerResource> broker = builder
            .AddServiceBroker("servicebroker", db)
            .WithApiKeyAuth(emptyKey);

        InvalidOperationException ex = await Assert.ThrowsExactlyAsync<InvalidOperationException>(
            () => EvaluateEnvironmentAsync(broker.Resource, DistributedApplicationOperation.Run));

        StringAssert.Contains(ex.Message, "empty-key");
    }

    [TestMethod]
    public async Task WithApiKeyAuth_PublishMode_ThrowsInvalidOperationException()
    {
        IDistributedApplicationBuilder builder = CreateBuilder();
        IResourceBuilder<SqlServerDatabaseResource> db = builder.AddSqlServer("sql").AddDatabase("brokerdb", databaseName: "ServiceBroker");
        IResourceBuilder<ParameterResource> key = builder.AddParameter("api-key", secret: true);

        IResourceBuilder<ServiceBrokerResource> broker = builder
            .AddServiceBroker("servicebroker", db)
            .WithApiKeyAuth(key);

        InvalidOperationException ex = await Assert.ThrowsExactlyAsync<InvalidOperationException>(
            () => EvaluateEnvironmentAsync(broker.Resource, DistributedApplicationOperation.Publish));

        StringAssert.Contains(ex.Message, "WithApiKeyHash");
    }

    [TestMethod]
    public async Task WithApiKeyHash_RunMode_NormalizesHexAndRejectsInvalidValuesWithoutLeaking()
    {
        string upperHex = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes("test-key")));
        IDistributedApplicationBuilder builder = CreateBuilder(new Dictionary<string, string?>
        {
            ["Parameters:valid-hash"] = upperHex,
        });
        IResourceBuilder<SqlServerDatabaseResource> db = builder.AddSqlServer("sql").AddDatabase("brokerdb", databaseName: "ServiceBroker");
        IResourceBuilder<ParameterResource> hashParam = builder.AddParameter("valid-hash", secret: true);

        IResourceBuilder<ServiceBrokerResource> broker = builder
            .AddServiceBroker("servicebroker", db)
            .WithApiKeyHash(hashParam);

        Dictionary<string, object> env = await EvaluateEnvironmentAsync(broker.Resource, DistributedApplicationOperation.Run);
        Assert.AreEqual(upperHex.ToLowerInvariant(), env["ServiceBroker__Security__Grpc__ApiKeys__0__KeySha256"]);

        const string BadSecretValue = "not-a-sha256-digest-secret-value";
        IDistributedApplicationBuilder badBuilder = CreateBuilder(new Dictionary<string, string?>
        {
            ["Parameters:bad-hash"] = BadSecretValue,
        });
        IResourceBuilder<SqlServerDatabaseResource> badDb = badBuilder.AddSqlServer("sql").AddDatabase("brokerdb", databaseName: "ServiceBroker");
        IResourceBuilder<ParameterResource> badHashParam = badBuilder.AddParameter("bad-hash", secret: true);
        IResourceBuilder<ServiceBrokerResource> badBroker = badBuilder
            .AddServiceBroker("servicebroker", badDb)
            .WithApiKeyHash(badHashParam);

        InvalidOperationException ex = await Assert.ThrowsExactlyAsync<InvalidOperationException>(
            () => EvaluateEnvironmentAsync(badBroker.Resource, DistributedApplicationOperation.Run));

        StringAssert.Contains(ex.Message, "bad-hash");
        Assert.IsFalse(ex.Message.Contains(BadSecretValue, StringComparison.Ordinal));
    }

    [TestMethod]
    public async Task WithApiKeyHash_PublishMode_BindsParameterResourceDirectly()
    {
        IDistributedApplicationBuilder builder = CreateBuilder();
        IResourceBuilder<SqlServerDatabaseResource> db = builder.AddSqlServer("sql").AddDatabase("brokerdb", databaseName: "ServiceBroker");
        IResourceBuilder<ParameterResource> hashParam = builder.AddParameter("broker-key-sha256", secret: true);

        IResourceBuilder<ServiceBrokerResource> broker = builder
            .AddServiceBroker("servicebroker", db)
            .WithApiKeyHash(hashParam, principal: "prod-client", allowAllOperations: true);

        Dictionary<string, object> env = await EvaluateEnvironmentAsync(broker.Resource, DistributedApplicationOperation.Publish);

        Assert.AreEqual("ApiKey", env["ServiceBroker__Security__Grpc__Mode"]);
        Assert.AreEqual("prod-client", env["ServiceBroker__Security__Grpc__ApiKeys__0__Principal"]);
        Assert.AreSame(hashParam.Resource, env["ServiceBroker__Security__Grpc__ApiKeys__0__KeySha256"]);
    }

    [TestMethod]
    public void ServiceBrokerApiKeyHasher_LongUtf8Key_MatchesStandardSha256()
    {
        string longKey = new('k', 400);
        string expected = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(longKey)));

        string actual = ServiceBrokerApiKeyHasher.ComputeLowerSha256Hex(longKey);

        Assert.AreEqual(expected, actual);
        Assert.IsTrue(ServiceBrokerApiKeyHasher.IsValidSha256Hex(actual));
        Assert.IsFalse(ServiceBrokerApiKeyHasher.IsValidSha256Hex(actual[..63]));
        Assert.IsFalse(ServiceBrokerApiKeyHasher.IsValidSha256Hex(actual[..63] + "z"));
        Assert.IsFalse(ServiceBrokerApiKeyHasher.IsValidSha256Hex(null));
    }

    private static IDistributedApplicationBuilder CreateBuilder(IDictionary<string, string?>? configValues = null)
    {
        IDistributedApplicationBuilder builder = DistributedApplication.CreateBuilder(new DistributedApplicationOptions
        {
            DisableDashboard = true,
        });

        if (configValues is not null)
        {
            builder.Configuration.AddInMemoryCollection(configValues);
        }

        return builder;
    }

    private static async Task<Dictionary<string, object>> EvaluateEnvironmentAsync(
        IResource resource,
        DistributedApplicationOperation operation)
    {
        DistributedApplicationExecutionContext executionContext = new(operation);
        EnvironmentCallbackContext callbackContext = new(
            executionContext,
            resource,
            new Dictionary<string, object>(StringComparer.Ordinal),
            CancellationToken.None);

        if (resource.TryGetAnnotationsOfType(out IEnumerable<EnvironmentCallbackAnnotation>? callbacks))
        {
            foreach (EnvironmentCallbackAnnotation callback in callbacks)
            {
                await callback.Callback(callbackContext);
            }
        }

        return callbackContext.EnvironmentVariables;
    }

    private static string? GetCreationScript(SqlServerDatabaseResource database)
    {
        IResourceAnnotation? annotation = database.Annotations
            .LastOrDefault(static a => string.Equals(
                a.GetType().FullName,
                "Aspire.Hosting.SqlServerCreateDatabaseScriptAnnotation",
                StringComparison.Ordinal));
        if (annotation is null)
        {
            return null;
        }

        PropertyInfo? scriptProperty = annotation.GetType().GetProperty("Script", BindingFlags.Instance | BindingFlags.Public);
        return scriptProperty?.GetValue(annotation) as string;
    }
}
