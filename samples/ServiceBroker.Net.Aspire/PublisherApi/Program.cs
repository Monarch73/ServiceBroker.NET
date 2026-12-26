using ServiceBroker.Aspire.Contracts;
using ServiceBroker.Aspire.PublisherApi;
using ServiceBroker.Aspire.ServiceDefaults;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Health;
using ServiceBroker.Net.Messaging;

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
        options.ApplicationName = "aspire-publisher-api";
    });
});

builder.Services.AddHealthChecks().AddServiceBrokerClientHealthCheck();

WebApplication app = builder.Build();

app.MapPost("/orders", async (
    CreateOrderRequest request,
    IPublishEndpoint publishEndpoint,
    TimeProvider timeProvider,
    CancellationToken cancellationToken) =>
{
    Dictionary<string, string[]> errors = [];

    if (string.IsNullOrWhiteSpace(request.OrderId))
    {
        errors["orderId"] = ["OrderId must be a non-empty string."];
    }

    if (request.TotalAmount <= 0m)
    {
        errors["totalAmount"] = ["TotalAmount must be greater than zero."];
    }

    if (errors.Count > 0)
    {
        return Results.ValidationProblem(errors);
    }

    OrderSubmitted order = new(request.OrderId, request.TotalAmount, timeProvider.GetUtcNow());
    await publishEndpoint.PublishAsync(order, cancellationToken);

    return Results.Accepted($"/orders/{Uri.EscapeDataString(request.OrderId)}", order);
});

app.MapDefaultEndpoints();

await app.RunAsync();
