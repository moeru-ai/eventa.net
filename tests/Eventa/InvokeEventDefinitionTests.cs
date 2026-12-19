using Eventa.Protocol.Invoke;

namespace Eventa.Tests;

public class InvokeEventDefinitionTests
{
    [Fact]
    public void Constructor_ExposesExpectedEventIdsFromTag()
    {
        InvokeEventDefinition<TestResponse, TestRequest> definition = new("users");

        Assert.Equal("users", definition.Tag);
        Assert.Equal("users-send", definition.SendId);
        Assert.Equal("users-send-error", definition.SendErrorId);
        Assert.Equal("users-send-stream-end", definition.SendStreamEndId);
        Assert.Equal("users-send-abort", definition.SendAbortId);
        Assert.Equal("users-receive-inv-1", definition.GetReceiveId("inv-1"));
        Assert.Equal("users-receive-error-inv-1", definition.GetReceiveErrorId("inv-1"));
        Assert.Equal("users-receive-stream-end-inv-1", definition.GetReceiveStreamEndId("inv-1"));

        Assert.Throws<ArgumentNullException>(() => definition.GetReceiveId(null!));
        Assert.Throws<ArgumentException>(() => definition.GetReceiveId(""));
        Assert.Throws<ArgumentNullException>(() => definition.GetReceiveErrorId(null!));
        Assert.Throws<ArgumentException>(() => definition.GetReceiveErrorId(""));
        Assert.Throws<ArgumentNullException>(() => definition.GetReceiveStreamEndId(null!));
        Assert.Throws<ArgumentException>(() => definition.GetReceiveStreamEndId(""));
    }

    private sealed record TestRequest(string Name);

    private sealed record TestResponse(string Id);
}
