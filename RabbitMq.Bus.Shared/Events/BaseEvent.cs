namespace QueueSystem.Bus.Shared.Events
{
    public abstract record BaseEvent
    {
        public static Guid MessageId => Guid.NewGuid();
        public static DateTime Created => DateTime.UtcNow;
    }
}
