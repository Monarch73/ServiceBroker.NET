using Aspire.Hosting.ApplicationModel;

IDistributedApplicationBuilder builder = DistributedApplication.CreateBuilder(args);

IResourceBuilder<SqlServerDatabaseResource> sqlDb = builder
    .AddSqlServer("sql")
    .AddDatabase("servicebroker-db", databaseName: "ServiceBroker");

IResourceBuilder<ServiceBrokerResource> broker = builder
    .AddServiceBroker("servicebroker", sqlDb)
    .WithManagementReadOnly(false);

builder.AddDotnetProject("publisher-api", "../PublisherApi/ServiceBroker.Aspire.PublisherApi.csproj")
    .WithHttpEndpoint(env: "ASPNETCORE_HTTP_PORTS")
    .WithExternalHttpEndpoints()
    .WithReference(broker)
    .WaitFor(broker);

builder.AddDotnetProject("order-worker", "../OrderWorker/ServiceBroker.Aspire.OrderWorker.csproj")
    .WithHttpEndpoint(env: "ASPNETCORE_HTTP_PORTS")
    .WithReference(broker)
    .WaitFor(broker);

await builder.Build().RunAsync();
