using QueueSystem.Bus.Shared;
using QueueSystem.Bus.Shared.Events;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text.Json;

namespace QueueSystem.WorkerService1.Consumers
{
    public class UserCreatedEventConsumer(IBusService busService) : BackgroundService
    {
        //  hooks
        private IChannel? _channel;
        public override async Task StartAsync(CancellationToken cancellationToken)
        {

            _channel = await busService.CreateChannel();
            //prefetch count
            await _channel.BasicQosAsync(0, 4, true, cancellationToken);

            string exchangeName = RabbitMqBusService.GetExchangeName<UserCreatedEvent>();
            await _channel!.QueueDeclareAsync("worker-service-1.event-queue", true, false, false, null, cancellationToken: cancellationToken);


            await _channel.QueueBindAsync("worker-service-1.event-queue", exchangeName, string.Empty, null, cancellationToken: cancellationToken);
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

            await _channel!.BasicConsumeAsync("worker-service-1.event-queue", false, "worker-service-1-consumer.tag",
                 consumer, cancellationToken: stoppingToken);

            //push ( rabbbitMQ)
            //pull (Kafka,Redis)
        }

        private async Task Consumer_ReceivedAsync(object sender, BasicDeliverEventArgs args)
        {
            try
            {
                string eventAsJsonString = System.Text.Encoding.UTF8.GetString(args.Body.ToArray());


                UserCreatedEvent? userCreatedEvent = JsonSerializer.Deserialize<UserCreatedEvent>(eventAsJsonString);
                Console.WriteLine($"User Created Event Consumed in Worker Service 1: {userCreatedEvent?.UserName} - {userCreatedEvent?.Email}");

                await _channel!.BasicAckAsync(args.DeliveryTag, true);

            }
            catch (Exception)
            {

                await _channel!.BasicRejectAsync(args.DeliveryTag, true);
            }




        }
    }
}
