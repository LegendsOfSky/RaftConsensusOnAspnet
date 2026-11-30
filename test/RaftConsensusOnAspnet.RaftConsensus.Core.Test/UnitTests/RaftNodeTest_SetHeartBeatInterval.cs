using System.Diagnostics;
using System.Threading.Channels;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests;

// ReSharper disable once InconsistentNaming
[Collection(nameof(RaftNodeTest_SetHeartBeatInterval))]
[CollectionDefinition($"{nameof(RaftNode.SetElectionTimeoutInterval)} test for RaftConsensusOnAspnet.RaftConsensus.Core.RaftNode")]
public class RaftNodeTest_SetHeartBeatInterval : RaftNodeTest
{
    private const string InitialGuidFragment = "3dcbb5e5";


    public RaftNodeTest_SetHeartBeatInterval(ITestOutputHelper testOutputIn) : base(testOutputIn) { }


    [Theory]
    [InlineData(1000)]
    [InlineData(1500)]
    [InlineData(2000)]
    [InlineData(2500)]
    private async Task SetHeartBeatInterval_HeartBeatIntervalChangedAtFollowerPhase_DoNothing(int heartBeatInterval)
    {
        const int ElectionInterval = 500;
        const int InitialHeartBeatInterval = 500;

        Task waitUnitTestTimeout = Task.Delay(
                (ElectionInterval + ElectionInterval + ExtendedPeriod) * OvertimeFactor ,
                TestContext.Current.CancellationToken
            );
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid nodeId = Guid.Parse($"{InitialGuidFragment}-bf66-0000-0000-000000000001");
            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            Channel<DateTime> timestamp = Channel.CreateUnbounded<DateTime>();

            RaftNode node = CreateBlankTestNode(nodeId , 3 , ElectionInterval , InitialHeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += async (_ , _ , _ , _) =>
            {
                await timestamp.Writer.WriteAsync(DateTime.Now);
                node.SetHeartBeatInterval(heartBeatInterval);
                node.SignalStop();
            };

            Task nodeStart = node.StartAsync();
            Task waitUntilElectionStart = Task.Delay(ElectionInterval);
            await Task.Delay(250);
            node.SetHeartBeatInterval(heartBeatInterval);
            await waitUntilElectionStart;
            DateTime expectTime = DateTime.Now;
            DateTime actualTime = await timestamp.Reader.ReadAsync();
            Assert.InRange((actualTime - expectTime).Milliseconds , -MaxTimeDeviation , MaxTimeDeviation);

            // node stopped when sending vote request to other nodes
            await nodeStart;
        }
    }

    [Theory]
    [InlineData(1000)]
    [InlineData(1500)]
    [InlineData(2000)]
    [InlineData(2500)]
    private async Task SetHeartBeatInterval_HeartBeatIntervalChangedAtCandidatePhase_DoNothing(int heartBeatInterval)
    {
        const int ElectionInterval = 500;
        const int InitialHeartBeatInterval = 500;

        Task waitUnitTestTimeout = Task.Delay(
                (ElectionInterval * 2 + InitialHeartBeatInterval + ExtendedPeriod) * OvertimeFactor ,
                TestContext.Current.CancellationToken
            );
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid nodeId = Guid.Parse($"{InitialGuidFragment}-6f8f-0000-0000-000000000001");
            Channel<DateTime> timestamp = Channel.CreateUnbounded<DateTime>();

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(nodeId , 3 , ElectionInterval , InitialHeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += async (_ , _ , _ , _) =>
            {
                await timestamp.Writer.WriteAsync(DateTime.Now);
                node.SetHeartBeatInterval(heartBeatInterval);
            };

            Task nodeStart = node.StartAsync();
            await timestamp.Reader.ReadAsync();
            await Task.Delay(ElectionInterval);
            DateTime expectTime = DateTime.Now;
            DateTime actualTime = await timestamp.Reader.ReadAsync();
            Assert.InRange((actualTime - expectTime).Milliseconds , -MaxTimeDeviation , MaxTimeDeviation);

            node.SignalStop();
            await nodeStart;
        }
    }

    [Theory]
    [InlineData(1000)]
    [InlineData(1500)]
    [InlineData(2000)]
    [InlineData(2500)]
    private async Task SetHeartBeatInterval_HeartBeatIntervalChangedAtLeaderPhase_RestartHeartBeatTimerAndSendHeartBeatAfterNewTimerEnd(int heartBeatInterval)
    {
        const int InitialElectionInterval = 500;
        const int InitialHeartBeatInterval = 500;

        Task waitUnitTestTimeout = Task.Delay(
                (InitialElectionInterval + InitialElectionInterval + heartBeatInterval + ExtendedPeriod) * OvertimeFactor ,
                TestContext.Current.CancellationToken
            );
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-27f4-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-27f4-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-27f4-0000-0000-000000000003");
            Channel<DateTime> timestamp = Channel.CreateUnbounded<DateTime>();

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , InitialElectionInterval , InitialHeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendAppendEntriesRequestsToOtherNodes += async (_ , _ , _ , _ , _) =>
            {
                await timestamp.Writer.WriteAsync(DateTime.Now);
                node.SetHeartBeatInterval(heartBeatInterval);
            };
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(node , [node2Id , node3Id] , null , null);

            Task nodeStart = node.StartAsync();
            await timestamp.Reader.ReadAsync();
            await Task.Delay(heartBeatInterval);
            DateTime expectTime = DateTime.Now;
            DateTime actualTime = await timestamp.Reader.ReadAsync();
            Assert.InRange((actualTime - expectTime).Milliseconds , -MaxTimeDeviation , MaxTimeDeviation);

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private void SetHeartBeatInterval_ChangeWhenNodeIsNotRunning_SuccessWithoutThrow()
    {
        const int Margin = 5000;

        RaftNode node = CreateBlankTestNode(Guid.NewGuid() , 2 , RaftNode.MinElectionTimeoutInterval , RaftNode.MinHeartBeatInterval , [] , []);
        for (int i = 0; i < Margin; i++)
            node.SetHeartBeatInterval(RaftNode.MinElectionTimeoutInterval + Margin);
        for (int i = 0; i < Margin; i++)
            node.SetHeartBeatInterval(int.MaxValue - Margin);
    }

    [Fact]
    private void SetHeartBeatInterval_SetWithInvalidRange_ThrowsArgumentOutOfRangeException()
    {
        const int Margin = 5000;

        RaftNode node = CreateBlankTestNode(Guid.NewGuid() , 2 , RaftNode.MinElectionTimeoutInterval , RaftNode.MinHeartBeatInterval , [] , []);
        for (int i = 1; i <= Margin; i++)
            Assert.Throws<ArgumentOutOfRangeException>(() => node.SetHeartBeatInterval(RaftNode.MinHeartBeatInterval - Margin));
        for (int i = 0; i < Margin; i++)
            Assert.Throws<ArgumentOutOfRangeException>(() => node.SetHeartBeatInterval(int.MinValue + Margin));
    }
}
