using System.Diagnostics;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests.RaftNodeTest;

public class RaftNodeTest_ProposeAsync : RaftNodeTest
{
    private const string InitialGuidFragment = "f2de0a00";


    public RaftNodeTest_ProposeAsync(ITestOutputHelper testOutputIn) : base(testOutputIn) { }



    [Fact]
    private async Task ProposeAsync_RaftNotRunning_ThrowInvalidOperationException()
    {
        const string SecondGuidFragment = "da3d";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);
            await Assert.ThrowsAsync<InvalidOperationException>(
                    () => node.ProposeAsync(LogEntryOperation.Put , "test" , 1)
                );
        }
    }
}
