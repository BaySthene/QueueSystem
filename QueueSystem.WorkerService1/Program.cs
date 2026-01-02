using Microsoft.Extensions.Options;
using QueueSystem.Bus.Shared;
using QueueSystem.Bus.Shared.Options;
using QueueSystem.ServiceDefaults;
using QueueSystem.WorkerService1.Consumers;

var builder = Host.CreateApplicationBuilder(args);

builder.AddServiceDefaults();
builder.Services.AddHostedService<UserCreatedEventConsumer>();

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

var host = builder.Build();
host.Run();
