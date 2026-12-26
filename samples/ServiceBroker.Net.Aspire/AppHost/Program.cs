const string EnableBrokerScript = """
    IF DB_ID(N'ServiceBroker') IS NULL
    BEGIN
        CREATE DATABASE [ServiceBroker];
    END;
    IF (SELECT is_broker_enabled FROM sys.databases WHERE name = N'ServiceBroker') = 0
    BEGIN
        ALTER DATABASE [ServiceBroker] SET ENABLE_BROKER WITH ROLLBACK IMMEDIATE;
    END;
    """;

IDistributedApplicationBuilder builder = DistributedApplication.CreateBuilder(args);

IResourceBuilder<SqlServerServerResource> sql = builder.AddSqlServer("sql");
IResourceBuilder<SqlServerDatabaseResource> sqlDb = sql
    .AddDatabase("ServiceBroker")
    .WithCreationScript(EnableBrokerScript);

IResourceBuilder<ContainerResource> broker = builder
    .AddContainer("servicebroker", "ghcr.io/monarch73/servicebroker.net", "6.0.4")
    .WithHttpEndpoint(port: 5000, targetPort: 5000, name: "http")
    .WithHttpEndpoint(port: 5001, targetPort: 5001, name: "grpc")
    .WithHttpHealthCheck("/health/ready", endpointName: "http")
    .WithEnvironment("ConnectionStrings__ServiceBroker", sqlDb)
    .WithEnvironment("ServiceBroker__ProvisioningMode", "AutoCreate")
    .WithEnvironment("OTEL_SERVICE_NAME", "servicebroker-service")
    .WithOtlpExporter()
    .WaitFor(sqlDb);

builder.AddDotnetProject("publisher-api", "../PublisherApi/ServiceBroker.Aspire.PublisherApi.csproj")
    .WithEnvironment("ServiceBroker__GrpcAddress", broker.GetEndpoint("grpc"))
    .WaitFor(broker);

builder.AddDotnetProject("order-worker", "../OrderWorker/ServiceBroker.Aspire.OrderWorker.csproj")
    .WithEnvironment("ServiceBroker__GrpcAddress", broker.GetEndpoint("grpc"))
    .WaitFor(broker);

await builder.Build().RunAsync();
