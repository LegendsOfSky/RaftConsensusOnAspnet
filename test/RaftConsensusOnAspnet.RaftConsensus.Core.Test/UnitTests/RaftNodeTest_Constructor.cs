using System.Diagnostics;
using System.Threading.Channels;
using RaftConsensusOnAspnet.RaftConsensus.Core.Dtos.InterNodeMessages;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;
using RaftConsensusOnAspnet.RaftConsensus.Core.Test.Fakes.Data;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests;

// ReSharper disable once InconsistentNaming
[Collection(nameof(RaftNodeTest_Constructor))]
[CollectionDefinition("Raft node constructor initialization test for RaftConsensusOnAspnet.RaftConsensus.Core.RaftNode")]
public class RaftNodeTest_Constructor : RaftNodeTest
{
    private const string InitialGuidFragment = "0034e692";


    public RaftNodeTest_Constructor(ITestOutputHelper testOutputIn) : base(testOutputIn) { }


    #region Different trace option
    [Fact]
    private async Task ConstructorInit_EmptyStandardTraces_NodeCanStartSuccessfully()
    {
        const string SecondGuidFragment = "c4d5";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid nodeId = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            InitInMemoryTrace(out _ , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(nodeId , 3 , int.MaxValue , int.MaxValue , [] , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += (_ , _ , _ , _) => Task.CompletedTask;
            node.SendAppendEntriesRequestsToOtherNodes += (_ , _ , _ , _ , _) => Task.CompletedTask;

            Task nodeStart = node.StartAsync();
            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task ConstructorInit_EmptyStandardAndDebugTraces_NodeCanStartSuccessfully()
    {
        const string SecondGuidFragment = "82f2";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid nodeId = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            RaftNode node = CreateBlankTestNode(nodeId , 3 , int.MaxValue , int.MaxValue , [] , []);
            node.SendVoteRequestToOtherNodes += (_ , _ , _ , _) => Task.CompletedTask;
            node.SendAppendEntriesRequestsToOtherNodes += (_ , _ , _ , _ , _) => Task.CompletedTask;

            Task nodeStart = node.StartAsync();
            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task ConstructorInit_EmptyDebugTraces_NodeCanStartSuccessfully()
    {
        const string SecondGuidFragment = "5dfe";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid nodeId = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out _);
            RaftNode node = CreateBlankTestNode(nodeId , 3 , int.MaxValue , int.MaxValue , standardTraceListeners , []);
            node.SendVoteRequestToOtherNodes += (_ , _ , _ , _) => Task.CompletedTask;
            node.SendAppendEntriesRequestsToOtherNodes += (_ , _ , _ , _ , _) => Task.CompletedTask;

            Task nodeStart = node.StartAsync();
            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task ConstructorInit_NullStandardTraces_NodeCanStartSuccessfully()
    {
        const string SecondGuidFragment = "e42d";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid nodeId = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            InitInMemoryTrace(out _ , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(nodeId , 3 , int.MaxValue , int.MaxValue , null , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += (_ , _ , _ , _) => Task.CompletedTask;
            node.SendAppendEntriesRequestsToOtherNodes += (_ , _ , _ , _ , _) => Task.CompletedTask;

            Task nodeStart = node.StartAsync();
            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task ConstructorInit_NullStandardAndDebugTraces_NodeCanStartSuccessfully()
    {
        const string SecondGuidFragment = "6bbf";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid nodeId = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            RaftNode node = CreateBlankTestNode(nodeId , 3 , int.MaxValue , int.MaxValue , null , null);
            node.SendVoteRequestToOtherNodes += (_ , _ , _ , _) => Task.CompletedTask;
            node.SendAppendEntriesRequestsToOtherNodes += (_ , _ , _ , _ , _) => Task.CompletedTask;

            Task nodeStart = node.StartAsync();
            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task ConstructorInit_NullDebugTraces_NodeCanStartSuccessfully()
    {
        const string SecondGuidFragment = "6ff4";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid nodeId = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out _);
            RaftNode node = CreateBlankTestNode(nodeId , 3 , int.MaxValue , int.MaxValue , standardTraceListeners , null);
            node.SendVoteRequestToOtherNodes += (_ , _ , _ , _) => Task.CompletedTask;
            node.SendAppendEntriesRequestsToOtherNodes += (_ , _ , _ , _ , _) => Task.CompletedTask;

            Task nodeStart = node.StartAsync();
            node.SignalStop();
            await nodeStart;
        }
    }
    #endregion

    #region Restart With/Without Existing Data
    [Fact]
    private async Task ConstructorInit_RestartWithKeepExistData_RaftRestartAsFollowerNodeWithExistData()
    {
        const int ElectionTimeoutInterval = int.MaxValue;
        const int HeartBeatInterval = int.MaxValue;
        const string SecondGuidFragment = "29d3";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            FakeLogEntriesToxicStorage logEntryStorage = new FakeLogEntriesToxicStorage(node1Id , standardTraceListeners , debugTraceListeners);
            FakeRaftNodeMetadataToxicStorage raftNodeMetadataStorage
                = new FakeRaftNodeMetadataToxicStorage(node1Id , standardTraceListeners , debugTraceListeners);
            RaftNode node = CreateBlankTestNode(
                    node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , logEntryStorage , raftNodeMetadataStorage ,
                    standardTraceListeners , debugTraceListeners
                );

            // run node for initial data generation
            Task round1 = node.StartAsync();
            AppendEntriesReply reply = node.HandleAppendEntries(
                    new AppendEntriesArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = 2 ,

                        LeaderCommit = 2 ,
                        PreviousLogIndex = 0 ,
                        PreviousLogTerm = 0 ,
                        Entries = [new AnnotationLogEntry()] ,
                    }
                );
            Assert.True(reply.AppendSuccess);
            await Task.Delay(200);
            Assert.Equal(2 , node.CurrentTerm);
            Assert.Equal(2 , node.LogEntries.Count);
            node.SignalStop();
            await round1;

            // round two for actual test
            node = RecreateTestNode(
                    node1Id , 3 , HeartBeatInterval , ElectionTimeoutInterval , logEntryStorage , raftNodeMetadataStorage ,
                    standardTraceListeners , debugTraceListeners
                );
            Task round2 = node.StartAsync();
            Assert.Equal(2 , node.CurrentTerm);
            Assert.Equal(2 , node.LogEntries.Count);
            node.SignalStop();
            await round2;
        }
    }

    [Fact]
    private async Task ConstructorInit_RestartWithKeepExistData_RaftRestartWithVoteInfoRestored()
    {
        const int ElectionTimeoutInterval = int.MaxValue;
        const int HeartBeatInterval = int.MaxValue;
        const string SecondGuidFragment = "b50f";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            VoteRequestReply reply;

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");
            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            FakeLogEntriesToxicStorage logEntriesStorage = new FakeLogEntriesToxicStorage(node1Id , standardTraceListeners , debugTraceListeners);
            FakeRaftNodeMetadataToxicStorage raftMetadataStorage = new FakeRaftNodeMetadataToxicStorage(node1Id , standardTraceListeners , debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);

            // run node for initial data generation
            Task round1 = node.StartAsync();
            reply = node.HandleVoteRequest(
                    new VoteRequestArgs
                    {
                        RequesterId = node2Id ,
                        RequesterTerm = node.CurrentTerm + 1 ,
                        ReceiverId = node.NodeId ,
                        RequesterLastLogIndex = node.LogEntries.Count - 1 ,
                        RequesterLastLogTerm = node.LogEntries[^1].Term ,
                    }
                );
            Assert.True(reply.VoteGranted);
            node.SignalStop();
            await round1;

            // round two for actual test
            node = RecreateTestNode(
                    node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , logEntriesStorage , raftMetadataStorage ,
                    standardTraceListeners , debugTraceListeners
                );
            Task round2 = node.StartAsync();
            reply = node.HandleVoteRequest(
                    new VoteRequestArgs
                    {
                        RequesterId = node2Id ,
                        RequesterTerm = node.CurrentTerm ,
                        ReceiverId = node.NodeId ,
                        RequesterLastLogIndex = node.LogEntries.Count - 1 ,
                        RequesterLastLogTerm = node.LogEntries[^1].Term ,
                    }
                );
            Assert.True(reply.VoteGranted);
            reply = node.HandleVoteRequest(
                    new VoteRequestArgs
                    {
                        RequesterId = node3Id ,
                        RequesterTerm = node.CurrentTerm ,
                        ReceiverId = node.NodeId ,
                        RequesterLastLogIndex = node.LogEntries.Count - 1 ,
                        RequesterLastLogTerm = node.LogEntries[^1].Term ,
                    }
                );
            Assert.False(reply.VoteGranted);

            node.SignalStop();
            await round2;
        }
    }

    [Fact]
    private async Task ConstructorInit_RestartWithRemoveExistData_RaftRestartAsNewNode()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = 500;
        const string SecondGuidFragment = "4cd9";

        Task waitUnitTestTimeout = Task.Delay(
                (ElectionTimeoutInterval * 2 + HeartBeatInterval + ExtendedPeriod) * 3 * OvertimeFactor ,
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
            Channel<bool> entriesAppended = Channel.CreateUnbounded<bool>();
            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            FakeLogEntriesToxicStorage logEntriesStorage = new FakeLogEntriesToxicStorage(node1Id , standardTraceListeners , debugTraceListeners);
            FakeRaftNodeMetadataToxicStorage raftMetadataStorage = new FakeRaftNodeMetadataToxicStorage(node1Id , standardTraceListeners , debugTraceListeners);

            // run node for initial data generation
            RaftNode node = CreateBlankTestNode(
                    node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , logEntriesStorage , raftMetadataStorage ,
                    standardTraceListeners , debugTraceListeners
                );
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(node , [node2Id , node3Id] , null , null);
            node.SendAppendEntriesRequestsToOtherNodes += CreateAppendEntriesToOtherNodesWithAlwaysSuccessFunction(
                    node , [node2Id , node3Id] , null , async (_ , _ , _ , _ , _) => await entriesAppended.Writer.WriteAsync(true)
                );
            Assert.Equal(0 , node.CurrentTerm);
            Assert.Empty(node.LogEntries);
            Task round1 = node.StartAsync();
            await entriesAppended.Reader.ReadAsync();
            await entriesAppended.Reader.ReadAsync();
            node.SignalStop();
            await round1;

            // round two for actual test
            node = CreateBlankTestNode(
                    node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval   , logEntriesStorage , raftMetadataStorage , standardTraceListeners , debugTraceListeners
                );
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(node , [node2Id , node3Id] , null , null);
            node.SendAppendEntriesRequestsToOtherNodes += CreateAppendEntriesToOtherNodesWithAlwaysSuccessFunction(
                    node , [node2Id , node3Id] , null , async (_ , _ , _ , _ , _) => await entriesAppended.Writer.WriteAsync(true)
                );
            Assert.Equal(0 , node.CurrentTerm);
            Assert.Empty(node.LogEntries);
            Task round2 = node.StartAsync();
            await entriesAppended.Reader.ReadAsync();
            await entriesAppended.Reader.ReadAsync();
            node.SignalStop();
            await round2;

            // round three to double-check if it works
            node = CreateBlankTestNode(
                    node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval   , logEntriesStorage , raftMetadataStorage , standardTraceListeners , debugTraceListeners
                );
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(node , [node2Id , node3Id] , null , null);
            node.SendAppendEntriesRequestsToOtherNodes += CreateAppendEntriesToOtherNodesWithAlwaysSuccessFunction(
                    node , [node2Id , node3Id] , null , async (_ , _ , _ , _ , _) => await entriesAppended.Writer.WriteAsync(true)
                );
            Assert.Equal(0 , node.CurrentTerm);
            Assert.Empty(node.LogEntries);
            Task round3 = node.StartAsync();
            await entriesAppended.Reader.ReadAsync();
            await entriesAppended.Reader.ReadAsync();

            node.SignalStop();
            await round3;
        }
    }

    [Fact]
    private async Task ConstructorInit_RestartWithRemoveExistData_RaftRestartWithoutVoteInfoRestored()
    {
        const int ElectionTimeoutInterval = int.MaxValue;
        const int HeartBeatInterval = int.MaxValue;
        const string SecondGuidFragment = "bca1";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            VoteRequestReply reply;

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");

            // run node for initial data generation
            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);

            Task round1 = node.StartAsync();
            reply = node.HandleVoteRequest(
                    new VoteRequestArgs
                    {
                        RequesterId = node2Id ,
                        RequesterTerm = node.CurrentTerm + 1 ,
                        ReceiverId = node.NodeId ,
                        RequesterLastLogIndex = node.LogEntries.Count - 1 ,
                        RequesterLastLogTerm = node.LogEntries[^1].Term ,
                    }
                );
            Assert.True(reply.VoteGranted);
            node.SignalStop();
            await round1;

            // round two for actual test
            node = CreateBlankTestNode(node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            Task round2 = node.StartAsync();
            reply = node.HandleVoteRequest(
                    new VoteRequestArgs
                    {
                        RequesterId = node3Id ,
                        RequesterTerm = node.CurrentTerm + 1 ,
                        ReceiverId = node.NodeId ,
                        RequesterLastLogIndex = node.LogEntries.Count - 1 ,
                        RequesterLastLogTerm = node.LogEntries[^1].Term ,
                    }
                );
            Assert.True(reply.VoteGranted);

            node.SignalStop();
            await round2;
        }
    }

    [Fact]
    private async Task ConstructorInit_StartWithRemoveExistData_PersistentStorageRemoveDataBeforeOtherWork()
    {
        const int ElectionTimeoutInterval = int.MaxValue;
        const int HeartBeatInterval = int.MaxValue;
        const string SecondGuidFragment = "0e86";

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
            FakeLogEntriesToxicStorage logEntriesStorage = new FakeLogEntriesToxicStorage(node1Id , standardTraceListeners , debugTraceListeners);
            FakeRaftNodeMetadataToxicStorage raftMetadataStorage = new FakeRaftNodeMetadataToxicStorage(node1Id , standardTraceListeners , debugTraceListeners);
            RaftNode node = CreateBlankTestNode(
                    node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , logEntriesStorage , raftMetadataStorage ,
                    standardTraceListeners , debugTraceListeners
                );
            Task nodeStart = node.StartAsync();
            node.SignalStop();
            await nodeStart;

            Assert.True(logEntriesStorage.RemovedExistingData);
            Assert.True(raftMetadataStorage.RemovedExistingData);
        }
    }
    #endregion

    [Theory]
    [InlineData(1000)]
    [InlineData(1500)]
    [InlineData(2000)]
    [InlineData(2500)]
    private async Task ConstructorInit_ElectionTimeoutInit_StartElectionAfterNodeStartAtSpecificInterval(int electionInterval)
    {
        Task waitUnitTestTimeout = Task.Delay(
                (electionInterval + ExtendedPeriod) * OvertimeFactor ,
                TestContext.Current.CancellationToken
            );
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid nodeId = Guid.Parse($"{InitialGuidFragment}-3d3b-0000-0000-000000000001");
            TaskCompletionSource nodeBecomeElectionTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(nodeId , 3 , electionInterval , int.MaxValue , standardTraceListeners , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += (_ , _ , _ , _) =>
            {
                nodeBecomeElectionTcs.SetResult();
                node.SignalStop();
                return Task.CompletedTask;
            };

            Task nodeStart = node.StartAsync();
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
}
