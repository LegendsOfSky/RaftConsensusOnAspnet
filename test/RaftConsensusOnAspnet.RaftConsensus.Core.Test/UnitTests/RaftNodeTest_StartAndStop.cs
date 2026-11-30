using System.Diagnostics;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests;

// ReSharper disable once InconsistentNaming
[Collection(nameof(RaftNodeTest_StartAndStop))]
[CollectionDefinition("Raft node StartAsync and SignalStop test for RaftConsensusOnAspnet.RaftConsensus.Core.RaftNode")]
public class RaftNodeTest_StartAndStop : RaftNodeTest
{
    private const string InitialGuidFragment = "23e18bb6";


    public RaftNodeTest_StartAndStop(ITestOutputHelper testOutputIn) : base(testOutputIn) { }


    [Fact]
    private async Task StartAsync_FollowerNoHeartBeatOrVoteRequestBeforeElectionTimeout_BecomeCandidate()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = int.MaxValue;
        const string SecondGuidFragment = "94a1";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval + ExtendedPeriod) * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            TaskCompletionSource nodeTimeoutTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 2 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += (_ , _ , _ , _) =>
            {
                nodeTimeoutTcs.SetResult();
                return Task.CompletedTask;
            };

            Task nodeStart = node.StartAsync();
            await nodeTimeoutTcs.Task;
            Assert.Equal(NodeRole.Candidate , node.Role);

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task StartAsync_StartAfterStart_ThrowsInvalidOperationException()
    {
        const string SecondGuidFragment = "ce05";

        Task waitUnitTestTimeout = Task.Delay((RegularTestTimeout) * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 2 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);
            Task nodeStart = node.StartAsync();
            await Assert.ThrowsAsync<InvalidOperationException>(node.StartAsync);
            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task StartAsyncStopStartAsync_StartAfterNodeStop_RaftRestartAsFollowerRole()
    {
        const string SecondGuidFragment = "968a";

        Task waitUnitTestTimeout = Task.Delay((RegularTestTimeout) * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Task nodeStart;

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 2 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);
            nodeStart = node.StartAsync();
            node.SignalStop();
            await nodeStart;
            nodeStart = node.StartAsync();
            Assert.True(node.IsRunning);
            Assert.Equal(NodeRole.Follower , node.Role);
            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task SignalStop_StopAfterStop_SecondStopDoNothing()
    {
        const string SecondGuidFragment = "9420";

        Task waitUnitTestTimeout = Task.Delay((RegularTestTimeout) * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 2 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);
            Task nodeStart = node.StartAsync();
            node.SignalStop();
            node.SignalStop();
            await nodeStart;
        }
    }
}
