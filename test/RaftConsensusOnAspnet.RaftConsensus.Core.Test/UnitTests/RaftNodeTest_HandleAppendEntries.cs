using System.Diagnostics;
using RaftConsensusOnAspnet.RaftConsensus.Core.Dtos.InterNodeMessages;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;
using RaftConsensusOnAspnet.RaftConsensus.Core.Test.Fakes.Data;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests;

// ReSharper disable once InconsistentNaming
[Collection(nameof(RaftNodeTest_HandleAppendEntries))]
[CollectionDefinition($"{nameof(RaftNode.HandleAppendEntries)} test for RaftConsensusOnAspnet.RaftConsensus.Core.RaftNode")]
public class RaftNodeTest_HandleAppendEntries : RaftNodeTest
{
    private const string InitialGuidFragment = "6aa36f26";


    public RaftNodeTest_HandleAppendEntries(ITestOutputHelper testOutputIn) : base(testOutputIn) { }


    #region Test over `AppendEntries RPC Receiver Implementation 1`, as written in Raft specification
    [Fact]
    private async Task HandleAppendEntries_RequesterTermEqualToRequestee_ReplyAppendSuccess()
    {
        const string SecondGuidFragment = "8838";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            AppendEntriesReply reply;

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);
            Assert.Equal(0 , node.CurrentTerm);
            Assert.Empty(node.LogEntries);

            Task nodeStart = node.StartAsync();
            reply = node.HandleAppendEntries(
                    new AppendEntriesArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = node.CurrentTerm ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 0 ,
                        PreviousLogTerm = 0 ,
                        Entries = [] ,
                    }
                );
            Assert.True(reply.AppendSuccess , "Expect append entries success, but rejected.");
            Assert.Equal(0 , node.CurrentTerm);

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task HandleAppendEntries_RequesterTermHigherThanRequestee_ReplyAppendSuccess()
    {
        const string SecondGuidFragment = "4bd4";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            AppendEntriesReply reply;

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);
            Assert.Equal(0 , node.CurrentTerm);
            Assert.Empty(node.LogEntries);

            Task nodeStart = node.StartAsync();
            reply = SendHeartBeat(node , node2Id , node.CurrentTerm + 1);
            Assert.True(reply.AppendSuccess , "Expect append entries success, but failed.");
            Assert.Equal(1 , node.CurrentTerm);

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task HandleAppendEntries_RequesterTermLowerThanRequestee_ReplyAppendFail()
    {
        const string SecondGuidFragment = "62b1";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            AppendEntriesReply reply;

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);
            Assert.Equal(0 , node.CurrentTerm);
            Assert.Empty(node.LogEntries);

            Task nodeStart = node.StartAsync();
            reply = SendHeartBeat(node , node2Id , node.CurrentTerm + 1);
            Assert.True(reply.AppendSuccess , "Expect append entries success, but failed.");
            Assert.Equal(1 , node.CurrentTerm);

            reply = SendHeartBeat(node , node2Id , node.CurrentTerm - 1);
            Assert.False(reply.AppendSuccess , "Expect append entries failed, but succeed.");

            node.SignalStop();
            await nodeStart;
        }
    }
    #endregion

    #region Test over `AppendEntries RPC Receiver Implementation 2`, as written in Raft specification
    [Fact]
    private async Task HandleAppendEntries_TermOfPreviousLogDoesNotMatchBetweenRequesterAndRequestee_ReplyAppendFail()
    {
        const string SecondGuidFragment = "d9b2";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            AppendEntriesReply reply;

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);

            Assert.Equal(0 , node.CurrentTerm);
            Assert.Empty(node.LogEntries);
            Task nodeStart = node.StartAsync();
            reply = node.HandleAppendEntries(
                    new AppendEntriesArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = node.CurrentTerm + 1 ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 0 ,
                        PreviousLogTerm = 0 ,
                        Entries = [new AnnotationLogEntry(Guid.NewGuid() , node.CurrentTerm + 1 , LogEntryOperation.None , null)] ,
                    }
                );
            Assert.True(reply.AppendSuccess , "Expect append entries success, but failed.");
            Assert.Equal(1 , node.CurrentTerm);

            reply = node.HandleAppendEntries(
                    new AppendEntriesArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = node.CurrentTerm ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 1 ,
                        PreviousLogTerm = node.LogEntries[^1].Term - 1 ,
                        Entries = [] ,
                    }
                );
            Assert.False(reply.AppendSuccess , "Expect append entries failed, but succeed.");

            reply = node.HandleAppendEntries(
                    new AppendEntriesArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = node.CurrentTerm ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 1 ,
                        PreviousLogTerm = node.LogEntries[^1].Term + 1 ,
                        Entries = [] ,
                    }
                );
            Assert.False(reply.AppendSuccess , "Expect append entries failed, but succeed.");

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task HandleAppendEntries_RequesteeDoesNotHavePreviousLogAssumedByNewLeader_ReplyAppendFail()
    {
        const string SecondGuidFragment = "5845";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            AppendEntriesReply reply;

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);
            Assert.Equal(0 , node.CurrentTerm);
            Assert.Empty(node.LogEntries);

            Task nodeStart = node.StartAsync();
            reply = SendHeartBeat(node , node2Id , node.CurrentTerm + 1);
            Assert.True(reply.AppendSuccess , "Expect append entries success, but failed.");
            Assert.Equal(1 , node.CurrentTerm);

            reply = node.HandleAppendEntries(
                    new AppendEntriesArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = node.CurrentTerm ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 1 ,
                        PreviousLogTerm = 1 ,
                        Entries = [] ,
                    }
                );
            Assert.False(reply.AppendSuccess , "Expect append entries failed, but succeed.");

            node.SignalStop();
            await nodeStart;
        }
    }
    #endregion

    #region Test over `AppendEntries RPC Receiver Implementation 3`, as written in Raft specification
    [Fact]
    private async Task HandleAppendEntries_ExistingTermConflicts_DeleteAllFutureEntriesStartAndIncludingTheConflictingLog()
    {
        const string SecondGuidFragment = "6627";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            AppendEntriesReply reply;

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);
            Assert.Equal(0 , node.CurrentTerm);
            Assert.Empty(node.LogEntries);

            Task nodeStart = node.StartAsync();
            reply = node.HandleAppendEntries(
                    new AppendEntriesArgs
                    {
                        RequestId = Guid.NewGuid() ,
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = 1 ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 0 ,
                        PreviousLogTerm = 0 ,
                        Entries =
                        [
                            new AnnotationLogEntry(Guid.NewGuid() , 1 , LogEntryOperation.None , null) ,
                            new AnnotationLogEntry(Guid.NewGuid() , 1 , LogEntryOperation.None , null) ,
                            new AnnotationLogEntry(Guid.NewGuid() , 1 , LogEntryOperation.None , null) ,
                        ] ,
                    }
                );
            Assert.True(reply.AppendSuccess , "Expect append entries success, but failed.");
            Assert.Equal(4 , node.LogEntries.Count);
            Assert.Equal(1 , node.CurrentTerm);
            foreach (AnnotationLogEntry entry in node.LogEntries.Skip(1))
                Assert.Equal(1 , entry.Term);

            reply = node.HandleAppendEntries(
                    new AppendEntriesArgs
                    {
                        RequestId = Guid.NewGuid() ,
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = 2 ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 0 ,
                        PreviousLogTerm = 0 ,
                        Entries =
                        [
                            new AnnotationLogEntry(Guid.NewGuid() , 2 , LogEntryOperation.None , null) ,
                            new AnnotationLogEntry(Guid.NewGuid() , 2 , LogEntryOperation.None , null) ,
                        ] ,
                    }
                );
            Assert.True(reply.AppendSuccess , "Expect append entries success, but failed.");
            Assert.Equal(3 , node.LogEntries.Count);
            foreach (AnnotationLogEntry entry in node.LogEntries.Skip(1))
                Assert.Equal(2 , entry.Term);

            reply = node.HandleAppendEntries(
                    new AppendEntriesArgs
                    {
                        RequestId = Guid.NewGuid() ,
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = 3 ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 0 ,
                        PreviousLogTerm = 0 ,
                        Entries = [] ,
                    }
                );
            Assert.True(reply.AppendSuccess , "Expect append entries success, but failed.");
            Assert.Single(node.LogEntries);

            node.SignalStop();
            await nodeStart;
        }
    }
    #endregion

    #region Test over `AppendEntries RPC Receiver Implementation 4`, as written in Raft specification
    [Fact]
    private async Task HandleAppendEntries_AppendEntriesWithCorrectArgs_AppendSuccess()
    {
        const string SecondGuidFragment = "828b";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            AppendEntriesReply reply;

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);
            Assert.Equal(0 , node.CurrentTerm);
            Assert.Empty(node.LogEntries);

            Task nodeStart = node.StartAsync();
            reply = node.HandleAppendEntries(
                    new AppendEntriesArgs
                    {
                        RequestId = Guid.NewGuid() ,
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = 1 ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 0 ,
                        PreviousLogTerm = 0 ,
                        Entries =
                        [
                            new AnnotationLogEntry(Guid.NewGuid() , 1 , LogEntryOperation.None , null) ,
                            new AnnotationLogEntry(Guid.NewGuid() , 1 , LogEntryOperation.None , null) ,
                            new AnnotationLogEntry(Guid.NewGuid() , 1 , LogEntryOperation.None , null) ,
                        ] ,
                    }
                );
            Assert.True(reply.AppendSuccess , "Expect append entries success, but failed.");
            Assert.Equal(4 , node.LogEntries.Count);
            Assert.Equal(1 , node.CurrentTerm);
            foreach (AnnotationLogEntry entry in node.LogEntries.Skip(1))
                Assert.Equal(1 , entry.Term);

            node.SignalStop();
            await nodeStart;
        }
    }
    #endregion

    /// <remarks> <b>REMARKS:</b> Log entries cannot be commited, but is not corrupted (can be read). </remarks>
    [Fact]
    private async Task HandleAppendEntries_CannotCommitToLogEntriesStorage_AppendFailedWithNoUpdateToLogRelatedField()
    {
        const string SecondGuidFragment = "a990";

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
            FakeLogEntriesToxicStorage logStorage = new FakeLogEntriesToxicStorage(node1Id , standardTraceListeners , debugTraceListeners);
            RaftNode node = CreateBlankTestNode(
                    node1Id , 3 , int.MaxValue , int.MaxValue ,
                    logStorage , new FakeRaftNodeMetadataToxicStorage(node1Id , standardTraceListeners , debugTraceListeners) ,
                    standardTraceListeners , debugTraceListeners
                );
            Assert.Equal(0 , node.CurrentTerm);
            Assert.InRange(node.LogEntries.Count , 0 , 1);  // either no log entries or an initial log entry created as specified in original paper

            Task nodeStart = node.StartAsync();
            await Task.Delay(50);
            logStorage.CommitSuccessRate = 0D;
            AppendEntriesReply reply = node.HandleAppendEntries(
                    new AppendEntriesArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = 1 ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 0 ,
                        PreviousLogTerm = 0 ,
                        Entries = [new AnnotationLogEntry()] ,
                    }
                );
            Assert.False(reply.AppendSuccess , "Expect append entries failed, but succeeded.");
            Assert.Single(node.LogEntries);

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task HandleAppendEntries_IncorrectReceiver_AppendFailed()
    {
        const string SecondGuidFragment = "48be";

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
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);
            Assert.Equal(0 , node.CurrentTerm);
            Assert.InRange(node.LogEntries.Count , 0 , 1);  // either no log entries or an initial log entry as specified in original paper

            Task nodeStart = node.StartAsync();
            AppendEntriesReply reply = node.HandleAppendEntries(
                    new AppendEntriesArgs
                    {
                        ReceiverId = node2Id ,
                        RequesterId = node3Id ,
                        RequesterTerm = 1 ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 0 ,
                        PreviousLogTerm = 0 ,
                        Entries = [] ,
                    }
                );
            Assert.False(reply.AppendSuccess , "Expect append entries failed, but succeeded.");
            Assert.Single(node.LogEntries);

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task HandleAppendEntries_PreviousLogHasIncorrectTerm_AppendFailed()
    {
        const string SecondGuidFragment = "c288";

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
            RaftNode node = CreateBlankTestNode(node1Id , 3 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);
            Assert.Equal(0 , node.CurrentTerm);
            Assert.InRange(node.LogEntries.Count , 0 , 1);

            Task nodeStart = node.StartAsync();
            AppendEntriesReply reply = node.HandleAppendEntries(
                    new AppendEntriesArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = 1 ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 0 ,
                        PreviousLogTerm = node.LogEntries[^1].Term + 1 ,
                        Entries = [] ,
                    }
                );
            Assert.False(reply.AppendSuccess , "Expect append entries failed, but succeeded.");
            Assert.Single(node.LogEntries);

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task HandleAppendEntries_RaftNotRunning_ThrowInvalidOperationException()
    {
        const string SecondGuidFragment = "da3d";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = Task.Run(PerformTest , TestContext.Current.CancellationToken);
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        void PerformTest()
        {
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);
            Assert.Throws<InvalidOperationException>(
                    () => node.HandleAppendEntries(
                            new AppendEntriesArgs
                            {
                                RequesterId = node2Id ,
                                RequesterTerm = 0 ,
                                ReceiverId = node.NodeId ,

                                LeaderCommit     = 0 ,
                                PreviousLogIndex = 0 ,
                                PreviousLogTerm  = 0 ,
                                Entries = [] ,
                            }
                        )
                );
        }
    }

    [Fact]
    private async Task HandleAppendEntries_RequesterTermLargerThanRequesteeTerm_AdvanceToRequesterTermAndBecomeFollower()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = int.MaxValue;
        const int MaxTestTimeForCandidateNodeTest = (ElectionTimeoutInterval + ExtendedPeriod) * OvertimeFactor;
        const int MaxTestTimeForLeaderNodeTest = (ElectionTimeoutInterval * 2 + ExtendedPeriod) * OvertimeFactor;
        const int NodeCount = 3;
        const string SecondGuidFragment = "6754";

        Task test , completedTask;
        Task waitUnitTestTimeout = Task.Delay(MaxTestTimeForCandidateNodeTest + MaxTestTimeForLeaderNodeTest , TestContext.Current.CancellationToken);

        testOutput.WriteLine("Test over candidate node:");
        test = PerformTestOnCandidateNode();
        completedTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completedTask , OverTimeMessage);
        await test;

        testOutput.WriteLine("\n\n\n\n");

        testOutput.WriteLine("Test over leader node:");
        test = PerformTestOnLeaderNode();
        completedTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completedTask , OverTimeMessage);
        await test;

        return;


        async Task PerformTestOnCandidateNode()
        {
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            TaskCompletionSource nodeBecomeCandidateTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(
                    node1Id , NodeCount , ElectionTimeoutInterval , HeartBeatInterval ,
                    standardTraceListeners , debugTraceListeners
                );
            node.SendVoteRequestToOtherNodes += (_ , _ , _ , _) =>
            {
                nodeBecomeCandidateTcs.SetResult();
                node.SetElectionTimeoutInterval(int.MaxValue);
                return Task.CompletedTask;
            };

            Task nodeStart = node.StartAsync();
            await nodeBecomeCandidateTcs.Task;
            Assert.Equal(NodeRole.Candidate , node.Role);
            SendHeartBeat(node , node2Id , node.CurrentTerm + 1);
            await Task.Delay(TestEvaluateWindow);
            Assert.Equal(NodeRole.Follower , node.Role);  // It sometime failed. If it failed, test it a few more round and see if 80% is success.

            node.SignalStop();
            await nodeStart;
        }

        async Task PerformTestOnLeaderNode()
        {
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");
            TaskCompletionSource nodeBecomeLeaderTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , NodeCount , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendAppendEntriesRequestsToOtherNodes += (_ , _ , _ , _ , _) =>
            {
                nodeBecomeLeaderTcs.SetResult();
                return Task.CompletedTask;
            };
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(node , [node2Id , node3Id] , null , null);

            Task nodeStart = node.StartAsync();
            await nodeBecomeLeaderTcs.Task;
            Assert.Equal(NodeRole.Leader , node.Role);
            SendHeartBeat(node , node2Id , node.CurrentTerm + 1);
            await Task.Delay(TestEvaluateWindow);
            Assert.Equal(NodeRole.Follower , node.Role);  // It sometime failed. If it failed, test it a few more round and see if 80% is success.

            node.SignalStop();
            await nodeStart;
        }
    }
}
