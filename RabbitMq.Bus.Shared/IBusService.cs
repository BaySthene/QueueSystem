using QueueSystem.Bus.Shared.Events;
using RabbitMQ.Client;

namespace QueueSystem.Bus.Shared
{
    public interface IBusService
    {
        Task Publish<T>(T message) where T : BaseEvent;
        Task<IChannel> CreateChannel();
    }
}
