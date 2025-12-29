using System.Text.Json;
using QueueSystem.Bus.Shared;
using QueueSystem.Bus.Shared.Events;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace QueueSystem.RabbitMq.Api.Consumer
{
    public class UserCreatedEventConsumer(IBusService busService) : BackgroundService
    {
        private IChannel? _channel;
        public override async Task StartAsync(CancellationToken cancellationToken)
        {
            _channel = await busService.CreateChannel();
            await _channel!.QueueDeclareAsync("api-user.created.event-queue", true, false, false, null, cancellationToken: cancellationToken);
            await _channel.QueueBindAsync("api-user.created.event-queue", "user.created.event-exchange", string.Empty, null, cancellationToken: cancellationToken);
            await base.StartAsync(cancellationToken);
        }

        public override async Task StopAsync(CancellationToken cancellationToken)
        {
            await _channel!.DisposeAsync();
            await base.StopAsync(cancellationToken);
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var consumer = new AsyncEventingBasicConsumer(_channel!);
            consumer.ReceivedAsync += OnConsumerOnReceivedAsync;
            await _channel!.BasicConsumeAsync("api-user.created.event-queue", true, "user.created.event-consumer.tag" , consumer, cancellationToken: stoppingToken);
        }

        private Task OnConsumerOnReceivedAsync(object sender, BasicDeliverEventArgs @event)
        {
           string eventAsJsonString = System.Text.Encoding.UTF8.GetString(@event.Body.ToArray());
           var userCreatedEvent = JsonSerializer.Deserialize<UserCreatedEvent>(eventAsJsonString);

           Console.WriteLine($"User Created Event Consumed in API Service: {userCreatedEvent?.UserId} - {userCreatedEvent?.Email}");

           return Task.CompletedTask;
        }
    }
}
