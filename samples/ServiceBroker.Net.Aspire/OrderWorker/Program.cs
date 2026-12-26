using ServiceBroker.Aspire.OrderWorker;
using ServiceBroker.Aspire.ServiceDefaults;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Health;

WebApplicationBuilder builder = WebApplication.CreateBuilder(args);

builder.AddServiceDefaults();

string grpcAddress = builder.Configuration.GetConnectionString("servicebroker")
    ?? builder.Configuration["ServiceBroker:GrpcAddress"]
    ?? "http://localhost:5001";
builder.Services.AddServiceBrokerClient(client =>
{
    client.UseBrokerService(options =>
    {
        options.ServiceAddress = new Uri(grpcAddress);
        options.ApplicationName = "aspire-order-worker";
    });

    client.ReceiveEndpoint("aspire-orders", endpoint =>
    {
        endpoint.ConfigureConsumer<OrderSubmittedConsumer>();
    });
});

builder.Services.AddHealthChecks().AddServiceBrokerClientHealthCheck();

WebApplication app = builder.Build();

app.MapDefaultEndpoints();

await app.RunAsync();
