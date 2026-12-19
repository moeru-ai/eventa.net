using Eventa;
using EventaExample.Contracts;

namespace EventaExample.Consumers;

public sealed class InventoryProjection(IEventContext context)
{
    private readonly List<string> _changes = [];

    public IReadOnlyList<string> Changes => _changes;

    public IDisposable Start()
    {
        return context.Subscribe(
            InventoryEvents.StockAdjusted.Id,
            delivery =>
            {
                if (delivery.eventa.body is StockAdjusted change)
                {
                    var sign = change.Delta >= 0 ? "+" : string.Empty;
                    _changes.Add($"{change.Sku}:{sign}{change.Delta} -> {change.QuantityOnHand}");
                }

                return Task.CompletedTask;
            }
        );
    }
}
