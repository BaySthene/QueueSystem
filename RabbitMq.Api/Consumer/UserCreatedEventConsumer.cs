using System.Text.Json;
using QueueSystem.Bus.Shared;
using QueueSystem.Bus.Shared.Events;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace QueueSystem.RabbitMq.Api.Consumer
{
    public class UserCreatedEventConsumer(IBusService busService) : BackgroundService
    {
        //  hooks
        private IChannel? _channel;
        public override async Task StartAsync(CancellationToken cancellationToken)
        {

            string exchangeName = RabbitMqBusService.GetExchangeName<UserCreatedEvent>();


            _channel = await busService.CreateChannel();
            await _channel!.QueueDeclareAsync("api-user.created.event-queue", true, false, false, null, cancellationToken: cancellationToken);


            await _channel.QueueBindAsync("api-user.created.event-queue", exchangeName, string.Empty, null, cancellationToken: cancellationToken);
            await base.StartAsync(cancellationToken);
        }
        //gracefully shutdown
        public override async Task StopAsync(CancellationToken cancellationToken)
        {

            await _channel!.DisposeAsync();
            await base.StopAsync(cancellationToken);
        }


        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {


            AsyncEventingBasicConsumer consumer = new AsyncEventingBasicConsumer(_channel!);

            consumer.ReceivedAsync += Consumer_ReceivedAsync;

            await _channel!.BasicConsumeAsync("api-user.created.event-queue", true, "user.created.event-consumer.tag",
                 consumer, cancellationToken: stoppingToken);





            //push ( rabbbitMQ)
            //pull (Kafka,Redis)
        }

        private Task Consumer_ReceivedAsync(object sender, BasicDeliverEventArgs @event)
        {


            string eventAsJsonString = System.Text.Encoding.UTF8.GetString(@event.Body.ToArray());


            UserCreatedEvent? userCreatedEvent = JsonSerializer.Deserialize<UserCreatedEvent>(eventAsJsonString);
            Console.WriteLine($"User Created Event Consumed in API Service: {userCreatedEvent?.UserName} - {userCreatedEvent?.Email}");
            return Task.CompletedTask;
        }
    }
}
