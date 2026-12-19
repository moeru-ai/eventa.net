using Eventa;
using EventaExample.Contracts;

namespace EventaExample.Producers;

public sealed class InventoryService(IEventContext context)
{
    private const string RuntimeContentType = "application/vnd.eventa.runtime-value; model=clr";
    private readonly Dictionary<string, int> _stock = new(StringComparer.OrdinalIgnoreCase);

    public Task AdjustStockAsync(string sku, int delta)
    {
        var quantityOnHand = _stock.GetValueOrDefault(sku) + delta;

        _stock[sku] = quantityOnHand;
        return context.EmitAsync(
            RuntimeContentType,
            new EventMessage(InventoryEvents.StockAdjusted.Id, new StockAdjusted(sku, delta, quantityOnHand))
        );
    }
}
