namespace QueueSystem.Bus.Shared.Events
{
    public abstract record BaseEvent
    {
        public Guid MessageId => Guid.NewGuid();
        public DateTime Created => DateTime.UtcNow;
    }
}
