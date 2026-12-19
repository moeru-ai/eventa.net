using System.Runtime.CompilerServices;

namespace Eventa.Tests;

public class IdiomaticApiTests
{
    [Fact]
    public async Task CreateInvokeClient_UsesConstructorDefinitionsAndContextRegistration()
    {
        using EventContext context = new();
        InvokeEventDefinition<string, string> definition = new("echo");

        using var _ = context.RegisterInvokeHandler(
            definition,
            (string request, CancellationToken _) => Task.FromResult($"handled:{request}")
        );

        var client = context.CreateInvokeClient(definition);
        var result = await client.InvokeAsync("request", CancellationToken.None);

        Assert.Equal("handled:request", result);
    }

    [Fact]
    public async Task CreateStreamClient_UsesContextStreamRegistration()
    {
        using EventContext context = new();
        InvokeEventDefinition<int, int> definition = new("count");

        using var _ = context.RegisterStreamHandler(definition, CountAsync);

        var client = context.CreateStreamClient(definition);

        List<int> results = [];
        await foreach (var value in client.InvokeAsync(3, CancellationToken.None))
        {
            results.Add(value);
        }

        Assert.Equal([1, 2, 3], results);

        static async IAsyncEnumerable<int> CountAsync(int request, [EnumeratorCancellation] CancellationToken _)
        {
            for (var value = 1; value <= request; value++)
            {
                await Task.Yield();
                yield return value;
            }
        }
    }
}
