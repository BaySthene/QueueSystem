using Microsoft.Extensions.Options;
using QueueSystem.Bus.Shared;
using QueueSystem.Bus.Shared.Options;
using QueueSystem.RabbitMq.Api.Consumer;
using QueueSystem.RabbitMq.Api.Services;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddOpenApi();

builder.Services.Configure<ServiceBusOption>(builder.Configuration.GetSection(nameof(ServiceBusOption)));
builder.Services.AddSingleton<ServiceBusOption>(sp =>
{
    var serviceBusOptions = sp.GetRequiredService<IOptions<ServiceBusOption>>();
    return serviceBusOptions.Value;
});
builder.Services.AddSingleton<IBusService, RabbitMqBusService>(sp =>
{
    var serviceBusOptions = sp.GetRequiredService<ServiceBusOption>();
    var rabbitMqBus = new RabbitMqBusService(serviceBusOptions);
    rabbitMqBus.Init().GetAwaiter().GetResult();
    return rabbitMqBus;
});
builder.Services.AddScoped<UserService>();
builder.Services.AddHostedService<UserCreatedEventConsumer>();
builder.Services.AddHostedService<UserCreatedEventConsumer2>();


var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.UseHttpsRedirection();

app.MapPost("/api/users", async (UserService userService) =>
{
    await userService.CreateUser();
    return Results.Ok("User created and event published.");
}).WithName("Create User");



app.Run();
