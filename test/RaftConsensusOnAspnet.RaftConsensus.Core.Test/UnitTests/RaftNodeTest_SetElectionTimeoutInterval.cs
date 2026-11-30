using System.Diagnostics;
using System.Threading.Channels;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests;

// ReSharper disable once InconsistentNaming
[Collection(nameof(RaftNodeTest_SetElectionTimeoutInterval))]
[CollectionDefinition($"{nameof(RaftNode.SetElectionTimeoutInterval)} test for RaftConsensusOnAspnet.RaftConsensus.Core.RaftNode")]
public class RaftNodeTest_SetElectionTimeoutInterval : RaftNodeTest
{
    private const string InitialGuidFragment = "6c320080";


    public RaftNodeTest_SetElectionTimeoutInterval(ITestOutputHelper testOutputIn) : base(testOutputIn) { }


    [Theory]
    [InlineData(1000)]
    [InlineData(1500)]
    [InlineData(2000)]
    [InlineData(2500)]
    private async Task SetElectionTimeoutInterval_ChangedAtFollowerPhase_UseNewTimerToWaitForHeartBeatSignal(int electionInterval)
    {
        const int DelayBeforeElectionTimeoutChanged = 200;

        Task waitUnitTestTimeout = Task.Delay(
                (DelayBeforeElectionTimeoutChanged + electionInterval + ExtendedPeriod) * OvertimeFactor ,
                TestContext.Current.CancellationToken
            );
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid nodeId = Guid.Parse($"{InitialGuidFragment}-b568-0000-0000-000000000001");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(nodeId , 2 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);
            TaskCompletionSource nodeBecomeElectionTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            node.SendVoteRequestToOtherNodes += (_ , _ , _ , _) =>
            {
                nodeBecomeElectionTcs.SetResult();
                node.SignalStop();
                return Task.CompletedTask;
            };

            Task nodeStart = node.StartAsync();
            await Task.Delay(DelayBeforeElectionTimeoutChanged);
            node.SetElectionTimeoutInterval(electionInterval);
            Task waitUntilExpectTime = Task.Delay(electionInterval);
            DateTime expectTime = DateTime.MinValue , actualTime = DateTime.MinValue;
            List<Task> tasks = [waitUntilExpectTime , nodeBecomeElectionTcs.Task];
            while (expectTime == DateTime.MinValue || actualTime == DateTime.MinValue)
            {
                Task completedTask = await Task.WhenAny(tasks);
                if (completedTask == waitUntilExpectTime)
                    expectTime = DateTime.Now;
                else if (completedTask == nodeBecomeElectionTcs.Task)
                    actualTime = DateTime.Now;
                tasks.Remove(completedTask);
            }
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
    private async Task SetElectionTimeoutInterval_ChangedAtCandidatePhase_UseNewTimerToWaitForResponseBeforeTimeout(int electionInterval)
    {
        const int InitialElectionInterval = 500;

        Task waitUnitTestTimeout = Task.Delay(
                (InitialElectionInterval + electionInterval + ExtendedPeriod) * OvertimeFactor ,
                TestContext.Current.CancellationToken
            );
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid nodeId = Guid.Parse($"{InitialGuidFragment}-b5df-0000-0000-000000000001");
            Channel<DateTime> voteRequestTimeStamp = Channel.CreateUnbounded<DateTime>();

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(nodeId , 2 , InitialElectionInterval , int.MaxValue , standardTraceListeners , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += async (_ , _ , _ , _) =>
            {
                ValueTask writeTimeStamp = voteRequestTimeStamp.Writer.WriteAsync(DateTime.Now);
                node.SetElectionTimeoutInterval(electionInterval);
                await writeTimeStamp;
            };

            Task nodeStart = node.StartAsync();
            await voteRequestTimeStamp.Reader.ReadAsync();
            await Task.Delay(electionInterval);
            DateTime expectTime = DateTime.Now;
            DateTime actualTime = await voteRequestTimeStamp.Reader.ReadAsync();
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
    private async Task SetElectionTimeoutInterval_ChangedAtLeaderPhase_DoNothing(int electionInterval)
    {
        const int InitialElectionInterval = 500;
        const int HeartBeatInterval = 1000;
        const string SecondGuidFragment = "39a9";

        Task waitUnitTestTimeout = Task.Delay(
                (InitialElectionInterval + electionInterval + HeartBeatInterval * 2 + ExtendedPeriod) * OvertimeFactor ,
                TestContext.Current.CancellationToken
            );
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");
            Channel<DateTime> timestamp = Channel.CreateUnbounded<DateTime>();

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , InitialElectionInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendAppendEntriesRequestsToOtherNodes += async (_ , _ , _ , _ , _) =>
            {
                await timestamp.Writer.WriteAsync(DateTime.Now);
                node.SetElectionTimeoutInterval(electionInterval);
            };
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(node , [node2Id , node3Id] , null , null);

            Task nodeStart = node.StartAsync();
            await timestamp.Reader.ReadAsync();
            await Task.Delay(HeartBeatInterval);
            DateTime expectTime = DateTime.Now;
            DateTime actualTime = await timestamp.Reader.ReadAsync();
            Assert.InRange((actualTime - expectTime).Milliseconds , -MaxTimeDeviation , MaxTimeDeviation);

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private void SetElectionTimeoutInterval_ChangeWhenNodeIsNotRunning_SuccessWithoutThrow()
    {
        const int Margin = 5000;

        RaftNode node = CreateBlankTestNode(Guid.NewGuid() , 2 , RaftNode.MinElectionTimeoutInterval , RaftNode.MinHeartBeatInterval , [] , []);
        for (int i = 0; i < Margin; i++)
            node.SetElectionTimeoutInterval(RaftNode.MinElectionTimeoutInterval + Margin);
        for (int i = 0; i < Margin; i++)
            node.SetElectionTimeoutInterval(int.MaxValue - Margin);
    }

    [Fact]
    private void SetElectionTimeoutInterval_SetWithInvalidRange_ThrowsArgumentOutOfRangeException()
    {
        const int Margin = 5000;

        RaftNode node = CreateBlankTestNode(Guid.NewGuid() , 2 , RaftNode.MinElectionTimeoutInterval , RaftNode.MinHeartBeatInterval , [] , []);
        for (int i = 1; i <= Margin; i++)
            Assert.Throws<ArgumentOutOfRangeException>(() => node.SetElectionTimeoutInterval(RaftNode.MinElectionTimeoutInterval - Margin));
        for (int i = 0; i < Margin; i++)
            Assert.Throws<ArgumentOutOfRangeException>(() => node.SetElectionTimeoutInterval(int.MinValue + Margin));
    }
}
