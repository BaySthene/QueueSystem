using Microsoft.Extensions.Options;
using QueueSystem.Bus.Shared.Options;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddOpenApi();

builder.Services.Configure<ServiceBusOption>(builder.Configuration.GetSection(nameof(ServiceBusOption)));
builder.Services.AddSingleton<ServiceBusOption>(sp =>
{
    var serviceBusOptions = sp.GetRequiredService<IOptions<ServiceBusOption>>();
    return serviceBusOptions.Value;
});

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.UseHttpsRedirection();



app.Run();
