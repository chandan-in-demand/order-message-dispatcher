namespace OrderMessageDispatcher;

public enum OrderEvent
{
    Create,
    Update,
    Cancel,
}

/// <summary>An OMS event as it sits on the message bus.</summary>
/// <param name="SequenceNumber">
/// Position in the source queue (what a broker would call the delivery/sequence number).
/// Used only for logging and for verifying ordering afterwards.
/// </param>
public sealed record OrderMessage(long SequenceNumber, int OrderId, OrderEvent Event)
{
    public override string ToString() => $"#{SequenceNumber} Order {OrderId} {Event}";
}
