using QueueSystem.Bus.Shared.Events;
using QueueSystem.Bus.Shared.Options;
using RabbitMQ.Client;

namespace QueueSystem.Bus.Shared
{
    public class RabbitMqBusService(ServiceBusOption serviceBusOption) : IBusService
    {
        public Task Publish<T>(T message) where T : BaseEvent
        {
            ConnectionFactory connectionFactory = new ConnectionFactory
            {
                Uri = new Uri(serviceBusOption.RabbitMqConnectionString)
            };

            var connection = connectionFactory.CreateConnectionAsync();
            
            return Task.CompletedTask;

        }
    }
}
