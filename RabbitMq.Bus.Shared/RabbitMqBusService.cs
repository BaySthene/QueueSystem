using System.Text.Json;
using QueueSystem.Bus.Shared.Events;
using QueueSystem.Bus.Shared.Options;
using RabbitMQ.Client;

namespace QueueSystem.Bus.Shared
{
    public class RabbitMqBusService(ServiceBusOption serviceBusOption) : IBusService
    {
        private IConnection? _connection;

        public async Task Init()
        {
            ConnectionFactory connectionFactory = new ConnectionFactory
            {
                Uri = new Uri(serviceBusOption.RabbitMqConnectionString)
            };
            _connection = await connectionFactory.CreateConnectionAsync();
            IChannel channel = await _connection!.CreateChannelAsync();
            await channel.ExchangeDeclareAsync(
                "user.created.event-exchange",
                ExchangeType.Fanout,
                true,
                false,
                null);
            await channel.DisposeAsync();


        }
        public async Task Publish<T>(T message) where T : BaseEvent
        {
          IChannel channel = await _connection!.CreateChannelAsync();
          var body = System.Text.Encoding.UTF8.GetBytes(JsonSerializer.Serialize(message));
          var properties = new BasicProperties
          {
              Persistent = true
          };
          await channel.BasicPublishAsync("user.created.event-exchange",string.Empty, false, properties, body);

          await channel.DisposeAsync();

        }

        public Task<IChannel> CreateChannel()
        {
            return _connection!.CreateChannelAsync();
        }
    } 
}
