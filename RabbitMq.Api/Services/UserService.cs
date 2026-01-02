using QueueSystem.Bus.Shared;
using QueueSystem.Bus.Shared.Events;

namespace QueueSystem.RabbitMq.Api.Services
{
    public class UserService(IBusService busService)
    {
        public async Task CreateUser()
        {
            foreach (var i in Enumerable.Range(1, 10).ToList())
            {
                await busService.PublishWithNoAck(new UserCreatedEvent(Guid.NewGuid(), $"BaySthene, Message: {i}", "muhammetkeskinxx@gmail.com",
                    "555 555 55 55"));
            }

           

        }
    }
}
