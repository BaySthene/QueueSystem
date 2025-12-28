namespace QueueSystem.Bus.Shared.Events;

public record UserCreatedEvent(Guid UserId, string UserName, string Email, string Phone) : BaseEvent;