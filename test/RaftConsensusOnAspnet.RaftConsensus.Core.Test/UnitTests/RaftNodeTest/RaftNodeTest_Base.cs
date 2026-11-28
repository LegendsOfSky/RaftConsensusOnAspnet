using System.Diagnostics;
using System.Threading.Channels;
using RaftConsensusOnAspnet.RaftConsensus.Core.Dtos.InterNodeMessages;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests.RaftNodeTest;

[Collection(nameof(RaftNodeTest_Base))]
[CollectionDefinition("Base test for RaftConsensusOnAspnet.RaftConsensus.Core.RaftNode")]
public class RaftNodeTest_Base : RaftNodeTest
{
    private const string InitialGuidFragment = "246b99fd";


    public RaftNodeTest_Base(ITestOutputHelper testOutputIn) : base(testOutputIn) { }


    #region Test on raft rules for each Raft role
    #region Candidate Node
    [Fact]
    private async Task CandidateRole_WhenAllVoteGranted_BecomeLeader()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = int.MaxValue;
        const string SecondGuidFragment = "5c5b";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 2 + ExtendedPeriod) * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Channel<bool> eventNotifyChannel = Channel.CreateUnbounded<bool>();
            InitTraces(
                    nameof(CandidateRole_WhenAllVoteGranted_BecomeLeader) , null ,
                    out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners
                );
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");

            RaftNode node = CreateBlankTestNode(node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendAppendEntriesRequestsToOtherNodes += async (_ , _ , _ , _ , _) => await eventNotifyChannel.Writer.WriteAsync(true);
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(
                    node , [node2Id , node3Id] , async (_ , _ , _ , _) =>
                    {
                        await eventNotifyChannel.Writer.WriteAsync(true);
                        await Task.Delay(TestEvaluateWindow);
                    } , null
                );

            Task nodeStart = node.StartAsync();
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Candidate , node.Role);
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Leader , node.Role);
            node.Stop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task CandidateRole_WhenMajorVoteGranted_BecomeLeader()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = int.MaxValue;
        const string SecondGuidFragment = "3767";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 2 + ExtendedPeriod) * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Channel<bool> eventNotifyChannel = Channel.CreateUnbounded<bool>();
            InitTraces(
                    nameof(CandidateRole_WhenMajorVoteGranted_BecomeLeader) , null ,
                    out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners
                );
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");

            RaftNode node = CreateBlankTestNode(node1Id , 5 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendAppendEntriesRequestsToOtherNodes += async (_ , _ , _ , _ , _) => await eventNotifyChannel.Writer.WriteAsync(true);
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(
                    node , [node2Id , node3Id] , async (_ , _ , _ , _) =>
                    {
                        await eventNotifyChannel.Writer.WriteAsync(true);
                        await Task.Delay(TestEvaluateWindow);
                    } , null
                );

            Task nodeStart = node.StartAsync();
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Candidate , node.Role);
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Leader , node.Role);
            node.Stop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task CandidateRole_WhenMinorVoteGranted_StartNewElection()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = int.MaxValue;
        const string SecondGuidFragment = "4ea0";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 3 + ExtendedPeriod) * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Channel<bool> eventNotifyChannel = Channel.CreateUnbounded<bool>();
            InitTraces(
                    nameof(CandidateRole_WhenMinorVoteGranted_StartNewElection) , null ,
                    out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners
                );
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");

            RaftNode node = CreateBlankTestNode(node1Id , 5 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(
                    node , [node2Id] , async (_ , _ , _ , _) => await eventNotifyChannel.Writer.WriteAsync(true) , null
                );

            Task nodeStart = node.StartAsync();
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Candidate , node.Role);
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Candidate , node.Role);
            node.Stop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task CandidateRole_WhenNoVoteResponse_StartNewElection()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = int.MaxValue;
        const string SecondGuidFragment = "9198";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 3 + ExtendedPeriod) * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Channel<bool> eventNotifyChannel = Channel.CreateUnbounded<bool>();
            InitTraces(
                    nameof(CandidateRole_WhenNoVoteResponse_StartNewElection) , null ,
                    out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners
                );
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");

            RaftNode node = CreateBlankTestNode(node1Id , 5 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += async Task (_ , _ , _ , _) => await eventNotifyChannel.Writer.WriteAsync(true);

            Task nodeStart = node.StartAsync();
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Candidate , node.Role);
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Candidate , node.Role);
            node.Stop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task CandidateRole_AppendEntriesReceivedFromLeaderWithSameTerm_BecomeFollower()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = int.MaxValue;
        const string SecondGuidFragment = "6871";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 2 + ExtendedPeriod) * OvertimeFactor , TestContext.Current.CancellationToken);

        testOutput.WriteLine("Test over candidate node:");
        Task test = PerformTest();
        Task completedTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completedTask , OverTimeMessage);
        await test;

        return;


        async Task PerformTest()
        {
            InitTraces(
                    $"{nameof(CandidateRole_AppendEntriesReceivedFromLeaderWithSameTerm_BecomeFollower)}_OnCandidateNode" , null ,
                    out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners
                );
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            TaskCompletionSource nodeBecomeCandidateTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            RaftNode node = CreateBlankTestNode(node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += (_ , _ , _ , _) =>
            {
                node.SetElectionTimeoutInterval(int.MaxValue);
                nodeBecomeCandidateTcs.SetResult();
                return Task.CompletedTask;
            };

            Task nodeStart = node.StartAsync();
            await nodeBecomeCandidateTcs.Task;
            Assert.Equal(NodeRole.Candidate , node.Role);
            AppendEntriesReply reply = SendHeartBeat(node , node2Id , node.CurrentTerm);
            Assert.True(reply.AppendSuccess , "Expect append success, but failed.");
            await Task.Delay(DatabaseCommitBufferPeriod);
            Assert.Equal(NodeRole.Follower , node.Role);  // FIXME sometime be come candidate

            node.Stop();
            await nodeStart;
        }
    }
    #endregion

    #region Leader Node
    [Fact]
    private async Task LeaderRole_AfterInit_SendAppendEntriesToOtherNodes()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = 500;
        const string SecondGuidFragment = "ce4a";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 2 + HeartBeatInterval + ExtendedPeriod) * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            TaskCompletionSource appendEntriesRequestSentTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            InitTraces(
                    nameof(LeaderRole_AfterInit_SendAppendEntriesToOtherNodes) , null ,
                    out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners
                );
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");

            RaftNode node = CreateBlankTestNode(node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendAppendEntriesRequestsToOtherNodes += (_ , _ , _ , _ , _) =>
            {
                appendEntriesRequestSentTcs.SetResult();
                return Task.CompletedTask;
            };
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(node , [node2Id , node3Id] , null , null);

            Task nodeStart = node.StartAsync();
            await appendEntriesRequestSentTcs.Task;
            Assert.Equal(NodeRole.Leader , node.Role);

            node.Stop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task LeaderRole_ReceivedAppendEntriesFailed_DecrementNextIndex()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = 500;
        const string SecondGuidFragment = "e2ae";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 2 + HeartBeatInterval * 3 + ExtendedPeriod) * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            IReadOnlyDictionary<Guid , int> nextIndexes;

            Channel<IReadOnlyDictionary<Guid , int>> nextIndexesFromNode = Channel.CreateUnbounded<IReadOnlyDictionary<Guid , int>>();
            Channel<bool> appendRequestSuccessOrNot = Channel.CreateUnbounded<bool>();

            InitTraces(
                    nameof(LeaderRole_ReceivedAppendEntriesFailed_DecrementNextIndex) , null ,
                    out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners
                );
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");

            RaftNode node = CreateBlankTestNode(node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendAppendEntriesRequestsToOtherNodes += CreateAppendEntriesToOtherNodesFunction(
                    node , [node2Id , node3Id] , async () => await appendRequestSuccessOrNot.Reader.ReadAsync() ,
                    async Task (_ ,  _ ,  _ ,  _ ,  nextIndexesIn) => await nextIndexesFromNode.Writer.WriteAsync(nextIndexesIn) , null
                );
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(node , [node2Id , node3Id] , null , null);

            Task nodeStart = node.StartAsync();
            AppendEntriesReply appendEntriesReply = node.HandleAppendEntries(
                    new AppendEntriesArgs
                    {
                        RequestId = Guid.NewGuid() ,
                        RequesterId = node2Id ,
                        RequesterTerm = 1 ,
                        ReceiverId = node.NodeId ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 0 ,
                        PreviousLogTerm = 0 ,
                        Entries =
                        [
                            new Int32LogEntry(Guid.NewGuid() , 1 , LogEntryOperation.Put , "test1" , 1) ,
                            new Int32LogEntry(Guid.NewGuid() , 1 , LogEntryOperation.Put , "test2" , 2) ,
                        ] ,
                    }
                );
            Assert.True(appendEntriesReply.AppendSuccess , "Expect 2 test entry to be appended to the node, but failed.");
            Assert.Equal(3 , node.LogEntries.Count);  // Total log entries count should be 2 newly appended and an initial entry.
            nextIndexes = await nextIndexesFromNode.Reader.ReadAsync();  // wait until test node become leader
            foreach ((_ , int nextIndex) in nextIndexes)
                Assert.Equal(3 , nextIndex);
            await appendRequestSuccessOrNot.Writer.WriteAsync(false);
            nextIndexes = await nextIndexesFromNode.Reader.ReadAsync();
            foreach ((_ , int nextIndex) in nextIndexes.Where(nextIndex => nextIndex.Key != Guid.Empty))
                Assert.Equal(2 , nextIndex);

            node.Stop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task LeaderRole_ReceivedMajorityOfMatchIndexLargerThanAnValueInCurrentTerm_SetCommitIndexToThatValue()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = 500;
        const string SecondGuidFragment = "61aa";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 2 + HeartBeatInterval * 3 + ExtendedPeriod) * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Channel<int> commitIndexChannel = Channel.CreateUnbounded<int>();
            InitTraces(
                    nameof(LeaderRole_ReceivedMajorityOfMatchIndexLargerThanAnValueInCurrentTerm_SetCommitIndexToThatValue) , null ,
                    out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners
                );
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");

            RaftNode node = CreateBlankTestNode(node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendAppendEntriesRequestsToOtherNodes += CreateAppendEntriesToOtherNodesWithAlwaysSuccessFunction(
                    node , [node2Id , node3Id] , async Task (_ ,  _ ,  commitIndex ,  _ ,  _) => await commitIndexChannel.Writer.WriteAsync(commitIndex) , null
                );
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(node , [node2Id , node3Id] , null , null);

            Task nodeStart = node.StartAsync();
            AppendEntriesReply appendEntriesReply = node.HandleAppendEntries(
                    new AppendEntriesArgs
                    {
                        RequestId = Guid.NewGuid() ,
                        RequesterId = node2Id ,
                        RequesterTerm = 1 ,
                        ReceiverId = node.NodeId ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 0 ,
                        PreviousLogTerm = 0 ,
                        Entries =
                        [
                            new Int32LogEntry(Guid.NewGuid() , 1 , LogEntryOperation.Put , "test1" , 1) ,
                            new Int32LogEntry(Guid.NewGuid() , 1 , LogEntryOperation.Put , "test2" , 2) ,
                        ] ,
                    }
                );
            Assert.True(appendEntriesReply.AppendSuccess , "Expect 2 test entry to be appended to the node, but failed.");
            Assert.Equal(3 , node.LogEntries.Count);  // Total log entries count should be 2 newly appended and an initial entry.
            Assert.Equal(0 , await commitIndexChannel.Reader.ReadAsync());
            Task propose = node.ProposeAsync(LogEntryOperation.Put , "test3" , 1);
            Assert.Equal(0 , await commitIndexChannel.Reader.ReadAsync());
            Assert.Equal(3 , await commitIndexChannel.Reader.ReadAsync());

            await propose;
            node.Stop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task LeaderRole_ReceivedMajorityOfMatchIndexLargerThanAnValueButNotInCurrentTerm_DoNothing()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = 500;
        const string SecondGuidFragment = "1c8f";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 2 + HeartBeatInterval * 3 + ExtendedPeriod) * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Channel<int> commitIndexChannel = Channel.CreateUnbounded<int>();
            InitTraces(
                    nameof(LeaderRole_ReceivedMajorityOfMatchIndexLargerThanAnValueButNotInCurrentTerm_DoNothing) , null ,
                    out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners
                );
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");

            RaftNode node = CreateBlankTestNode(node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendAppendEntriesRequestsToOtherNodes += CreateAppendEntriesToOtherNodesWithAlwaysSuccessFunction(
                    node , [node2Id , node3Id] , async Task (_ ,  _ ,  commitIndex ,  _ ,  _) =>
                    {
                        await commitIndexChannel.Writer.WriteAsync(commitIndex);
                        await Task.Delay(TestEvaluateWindow);
                    } , null
                );
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(node , [node2Id , node3Id] , null , null);

            Task nodeStart = node.StartAsync();
            AppendEntriesReply appendEntriesReply = node.HandleAppendEntries(
                    new AppendEntriesArgs
                    {
                        RequestId = Guid.NewGuid() ,
                        RequesterId = node2Id ,
                        RequesterTerm = 1 ,
                        ReceiverId = node.NodeId ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 0 ,
                        PreviousLogTerm = 0 ,
                        Entries =
                        [
                            new Int32LogEntry(Guid.NewGuid() , 1 , LogEntryOperation.Put , "test1" , 1) ,
                            new Int32LogEntry(Guid.NewGuid() , 1 , LogEntryOperation.Put , "test2" , 2) ,
                        ] ,
                    }
                );
            Assert.True(appendEntriesReply.AppendSuccess , "Expect 2 test entry to be appended to the node, but failed.");
            Assert.Equal(3 , node.LogEntries.Count);  // Total log entries count should be 2 newly appended and an initial entry.
            Assert.Equal(0 , await commitIndexChannel.Reader.ReadAsync());
            Assert.Equal(0 , await commitIndexChannel.Reader.ReadAsync());

            node.Stop();
            await nodeStart;
        }
    }
    #endregion
    #endregion
}
