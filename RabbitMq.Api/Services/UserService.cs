using QueueSystem.Bus.Shared;
using QueueSystem.Bus.Shared.Events;

namespace QueueSystem.RabbitMq.Api.Services
{
    public class UserService(IBusService busService)
    {
        public async Task CreateUser()
        {

            await busService.Publish(new UserCreatedEvent(Guid.NewGuid(), "BaySthene", "muhammetkeskinxx@gmail.com",
                "555 555 55 55"));

        }
    }
}
