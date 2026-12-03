using System.Diagnostics;
using RaftConsensusOnAspnet.RaftConsensus.Core.Dtos.InterNodeMessages;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests;

// ReSharper disable once InconsistentNaming
[Collection(nameof(RaftNodeTest_HandleVoteRequest))]
[CollectionDefinition($"{nameof(RaftNode.HandleVoteRequest)} test for RaftConsensusOnAspnet.RaftConsensus.Core.RaftNode")]
public class RaftNodeTest_HandleVoteRequest : RaftNodeTest
{
    private const string InitialGuidFragment = "bc516d81";


    public RaftNodeTest_HandleVoteRequest(ITestOutputHelper testOutputIn) : base(testOutputIn) { }


    #region Test over `RequestVote RPC Receiver Implementation 1`, as written in Raft specification
    [Fact]
    private async Task HandleVoteRequest_RequesterTermEqualRequesteeTerm_VoteGranted()
    {
        const string SecondGuidFragment = "9613";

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
            Assert.Empty(node.LogEntries);

            Task nodeStart = node.StartAsync();
            node.HandleAppendEntries(  // Advance node into term 2
                    new AppendEntriesArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = 2 ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 0 ,
                        PreviousLogTerm = 0 ,
                        Entries = [new AnnotationLogEntry()] ,
                    }
                );
            Assert.Equal(2 , node.CurrentTerm);

            // Core test logic
            VoteRequestReply reply = node.HandleVoteRequest(
                    new VoteRequestArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = node.CurrentTerm ,
                        RequesterLastLogTerm = node.LogEntries[^1].Term ,
                        RequesterLastLogIndex = node.LogEntries.Count - 1 ,
                    }
                );
            Assert.True(reply.VoteGranted , "Expect vote granted, but rejected");

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task HandleVoteRequest_RequesterTermHigherThanRequesteeTerm_VoteGranted()
    {
        const string SecondGuidFragment = "6f32";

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
            Assert.Empty(node.LogEntries);

            Task nodeStart = node.StartAsync();
            node.HandleAppendEntries(  // Advance node into term 2
                    new AppendEntriesArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = 2 ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 0 ,
                        PreviousLogTerm = 0 ,
                        Entries = [new AnnotationLogEntry()] ,
                    }
                );
            Assert.Equal(2 , node.CurrentTerm);

            // Core test logic
            VoteRequestReply reply = node.HandleVoteRequest(
                    new VoteRequestArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = node.CurrentTerm + 1 ,
                        RequesterLastLogTerm = node.LogEntries[^1].Term ,
                        RequesterLastLogIndex = node.LogEntries.Count - 1 ,
                    }
                );
            Assert.True(reply.VoteGranted , "Expect vote granted, but rejected");

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task HandleVoteRequest_RequesterTermLowerThanRequesteeTerm_VoteRejected()
    {
        const string SecondGuidFragment = "88b9";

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
            Assert.Empty(node.LogEntries);

            Task nodeStart = node.StartAsync();
            node.HandleAppendEntries(  // Advance node into term 2
                    new AppendEntriesArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = 2 ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 0 ,
                        PreviousLogTerm = 0 ,
                        Entries = [new AnnotationLogEntry()] ,
                    }
                );
            Assert.Equal(2 , node.CurrentTerm);

            // Core test logic
            VoteRequestReply reply = node.HandleVoteRequest(
                    new VoteRequestArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = node.CurrentTerm - 1 ,
                        RequesterLastLogTerm = node.LogEntries[^1].Term ,
                        RequesterLastLogIndex = node.LogEntries.Count - 1 ,
                    }
                );
            Assert.False(reply.VoteGranted , "Expect vote rejected, but granted");

            node.SignalStop();
            await nodeStart;
        }
    }
    #endregion

    #region Test over `RequestVote RPC Receiver Implementation 2`, as written in Raft specification
    [Fact]
    private async Task HandleVoteRequest_RequesterHasLessLogsCompareToRequestee_VoteRejected()
    {
        const string SecondGuidFragment = "ffd5";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            AppendEntriesReply appendEntriesReply;

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);
            Assert.Equal(0 , node.CurrentTerm);
            Assert.Empty(node.LogEntries);

            Task nodeStart = node.StartAsync();
            appendEntriesReply = node.HandleAppendEntries(  // Add log entries to the node
                    new AppendEntriesArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = 2 ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 0 ,
                        PreviousLogTerm = 0 ,
                        Entries = [new AnnotationLogEntry() , new AnnotationLogEntry() , new AnnotationLogEntry()] ,
                    }
                );
            Assert.True(appendEntriesReply.AppendSuccess , "Expect append entries success, but failed.");
            Assert.Equal(2 , node.CurrentTerm);
            Assert.Equal(4 , node.LogEntries.Count);

            appendEntriesReply = SendHeartBeat(node , node2Id , 2);  // fake leader sends commit signal
            Assert.True(appendEntriesReply.AppendSuccess , "Expect append entries success, but failed.");
            Assert.Equal(2 , node.CurrentTerm);
            Assert.Equal(4 , node.LogEntries.Count);

            // Core test logic
            VoteRequestReply voteResponse = node.HandleVoteRequest(
                    new VoteRequestArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = node.CurrentTerm ,
                        RequesterLastLogTerm = node.LogEntries[^1].Term ,
                        RequesterLastLogIndex = node.LogEntries.Count - 2 ,  // requester last log index < requestee last log index
                    }
                );
            Assert.False(voteResponse.VoteGranted , "Expect vote rejected, but granted.");

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task HandleVoteRequest_RequesterHasMoreLogsCompareToRequestee_VoteGranted()
    {
        const string SecondGuidFragment = "00b3";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            AppendEntriesReply appendEntriesReply;

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);
            Assert.Equal(0 , node.CurrentTerm);
            Assert.Empty(node.LogEntries);
            Task nodeStart = node.StartAsync();
            appendEntriesReply = node.HandleAppendEntries(  // Add log entries to the node
                    new AppendEntriesArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = 2 ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 0 ,
                        PreviousLogTerm = 0 ,
                        Entries = [new AnnotationLogEntry() , new AnnotationLogEntry() , new AnnotationLogEntry()] ,
                    }
                );
            Assert.True(appendEntriesReply.AppendSuccess , "Expect append entries success, but failed.");
            Assert.Equal(2 , node.CurrentTerm);
            Assert.Equal(4 , node.LogEntries.Count);

            appendEntriesReply = node.HandleAppendEntries(  // fake leader sends commit signal
                    new AppendEntriesArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = 2 ,

                        LeaderCommit     = node.LogEntries.Count - 1 ,
                        PreviousLogIndex = node.LogEntries.Count - 1 ,
                        PreviousLogTerm = node.LogEntries[^1].Term ,
                        Entries = [] ,
                    }
                );
            Assert.True(appendEntriesReply.AppendSuccess , "Expect append entries success, but failed.");
            Assert.Equal(2 , node.CurrentTerm);
            Assert.Equal(4 , node.LogEntries.Count);

            // Core test logic
            VoteRequestReply voteResponse = node.HandleVoteRequest(
                    new VoteRequestArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = node.CurrentTerm ,
                        RequesterLastLogTerm = node.LogEntries[^1].Term ,
                        RequesterLastLogIndex = node.LogEntries.Count ,  // requester last log index > requestee last log index
                    }
                );
            Assert.True(voteResponse.VoteGranted , "Expect vote granted, but rejected.");

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task HandleVoteRequest_RequesterHasSameLogAsRequestee_VoteGranted()
    {
        const string SecondGuidFragment = "93e5";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            AppendEntriesReply appendEntriesReply;

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);
            Assert.Equal(0 , node.CurrentTerm);
            Assert.Empty(node.LogEntries);

            Task nodeStart = node.StartAsync();
            appendEntriesReply = node.HandleAppendEntries(  // Add log entries to the node
                    new AppendEntriesArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = 2 ,

                        LeaderCommit = 0 ,
                        PreviousLogIndex = 0 ,
                        PreviousLogTerm = 0 ,
                        Entries = [new AnnotationLogEntry() , new AnnotationLogEntry() , new AnnotationLogEntry()] ,
                    }
                );
            Assert.True(appendEntriesReply.AppendSuccess , "Expect append entries success, but failed.");
            Assert.Equal(2 , node.CurrentTerm);
            Assert.Equal(4 , node.LogEntries.Count);

            appendEntriesReply = node.HandleAppendEntries(  // fake leader sends commit signal
                    new AppendEntriesArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = 2 ,

                        LeaderCommit     = node.LogEntries.Count - 1 ,
                        PreviousLogIndex = node.LogEntries.Count - 1 ,
                        PreviousLogTerm = node.LogEntries[^1].Term ,
                        Entries = [] ,
                    }
                );
            Assert.True(appendEntriesReply.AppendSuccess , "Expect append entries success, but failed.");
            Assert.Equal(2 , node.CurrentTerm);
            Assert.Equal(4 , node.LogEntries.Count);

            // Core test logic
            VoteRequestReply voteResponse = node.HandleVoteRequest(
                    new VoteRequestArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = node.CurrentTerm ,
                        RequesterLastLogTerm = node.LogEntries[^1].Term ,
                        RequesterLastLogIndex = node.LogEntries.Count - 1 ,  // requester last log index == requestee last log index
                    }
                );
            Assert.True(voteResponse.VoteGranted , "Expect vote granted, but rejected.");

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task HandleVoteRequest_RequesteeHasVoteForAnotherNode_VoteRejected()
    {
        const string SecondGuidFragment = "c563";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            VoteRequestReply voteResponse;

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);

            Task nodeStart = node.StartAsync();
            voteResponse = node.HandleVoteRequest(
                    new VoteRequestArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = node.CurrentTerm ,
                        RequesterLastLogTerm = node.LogEntries[^1].Term ,
                        RequesterLastLogIndex = node.LogEntries.Count - 1 ,
                    }
                );
            Assert.True(voteResponse.VoteGranted , "Expect vote granted, but rejected.");
            voteResponse = node.HandleVoteRequest(
                    new VoteRequestArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node3Id ,
                        RequesterTerm = node.CurrentTerm ,
                        RequesterLastLogTerm = node.LogEntries[^1].Term ,
                        RequesterLastLogIndex = node.LogEntries.Count - 1 ,
                    }
                );
            Assert.False(voteResponse.VoteGranted , "Expect vote reject (because requestee has voted for another node), but granted.");

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task HandleVoteRequest_RequesteeHasVoteForCandidate_VoteGrantedAgain()
    {
        const string SecondGuidFragment = "6af1";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            VoteRequestReply voteResponse;

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);

            Task nodeStart = node.StartAsync();
            voteResponse = node.HandleVoteRequest(
                    new VoteRequestArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = node.CurrentTerm ,
                        RequesterLastLogTerm = node.LogEntries[^1].Term ,
                        RequesterLastLogIndex = node.LogEntries.Count - 1 ,
                    }
                );
            Assert.True(voteResponse.VoteGranted , "Expect vote granted, but rejected.");
            voteResponse = node.HandleVoteRequest(
                    new VoteRequestArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = node.CurrentTerm ,
                        RequesterLastLogTerm = node.LogEntries[^1].Term ,
                        RequesterLastLogIndex = node.LogEntries.Count - 1 ,
                    }
                );
            Assert.True(voteResponse.VoteGranted , "Expect vote granted (because requestee has previously voted for requester), but rejected.");

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task HandleVoteRequest_RequesteeHasVoteForAnotherNodeAtLowerTerm_VoteGranted()
    {
        const string SecondGuidFragment = "ed76";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            VoteRequestReply voteResponse;

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , int.MaxValue , int.MaxValue , standardTraceListeners , debugTraceListeners);

            Task nodeStart = node.StartAsync();
            voteResponse = node.HandleVoteRequest(
                    new VoteRequestArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node2Id ,
                        RequesterTerm = node.CurrentTerm ,
                        RequesterLastLogTerm = node.LogEntries[^1].Term ,
                        RequesterLastLogIndex = node.LogEntries.Count - 1 ,
                    }
                );
            Assert.True(voteResponse.VoteGranted , "Expect vote granted, but rejected.");
            voteResponse = node.HandleVoteRequest(
                    new VoteRequestArgs
                    {
                        ReceiverId = node.NodeId ,
                        RequesterId = node3Id ,
                        RequesterTerm = node.CurrentTerm + 1 ,
                        RequesterLastLogTerm = node.LogEntries[^1].Term ,
                        RequesterLastLogIndex = node.LogEntries.Count - 1 ,
                    }
                );
            Assert.True(voteResponse.VoteGranted , "Expect vote granted, but rejected.");

            node.SignalStop();
            await nodeStart;
        }
    }
    #endregion

    [Fact]
    private async Task HandleVoteRequest_IncorrectReceiver_VoteRejected()
    {
        const string SecondGuidFragment = "0330";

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
            Assert.Empty(node.LogEntries);

            Task nodeStart = node.StartAsync();
            VoteRequestReply reply = node.HandleVoteRequest(
                    new VoteRequestArgs
                    {
                        ReceiverId = node2Id ,
                        RequesterId = node3Id ,
                        RequesterTerm = node.CurrentTerm ,
                        RequesterLastLogTerm = node.LogEntries[^1].Term ,
                        RequesterLastLogIndex = node.LogEntries.Count - 1 ,
                    }
                );
            Assert.False(reply.VoteGranted , "Expect vote rejected, but granted");

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task HandleVoteRequest_RaftNotRunning_ThrowInvalidOperationException()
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
                    () => node.HandleVoteRequest(
                            new VoteRequestArgs
                            {
                                RequesterId = node2Id ,
                                RequesterTerm = 0 ,
                                ReceiverId = node.NodeId ,
                                RequesterLastLogIndex = 0 ,
                                RequesterLastLogTerm = 0 ,
                            }
                        )
                );
            Assert.Throws<InvalidOperationException>(  // It should always grant votes because requester has always the most updated log.
                    () => node.HandleVoteRequest(
                            new VoteRequestArgs
                            {
                                RequesterId = node2Id ,
                                RequesterTerm = 0 ,
                                ReceiverId = node.NodeId ,
                                RequesterLastLogIndex = int.MaxValue ,
                                RequesterLastLogTerm = int.MaxValue ,
                            }
                        )
                );
        }
    }

    [Fact]
    private async Task HandleVoteRequest_RequesterTermLargerThanRequesteeTerm_AdvanceToRequesterTermAndBecomeFollower()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = int.MaxValue;
        const int MaxTestTimeForCandidateNodeTest = (ElectionTimeoutInterval + DatabaseCommitBufferPeriod + ExtendedPeriod) * OvertimeFactor;
        const int MaxTestTimeForLeaderNodeTest = (ElectionTimeoutInterval * 2 + DatabaseCommitBufferPeriod + ExtendedPeriod) * OvertimeFactor;
        const int NodeCount = 3;
        const string SecondGuidFragment = "fb87";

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
            RaftNode node = CreateBlankTestNode(node1Id , NodeCount , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += (_ , _ , _ , _) =>
            {
                node.SetElectionTimeoutInterval(int.MaxValue);
                nodeBecomeCandidateTcs.SetResult();
                return Task.CompletedTask;
            };

            Task nodeStart = node.StartAsync();
            await nodeBecomeCandidateTcs.Task;
            Assert.Equal(NodeRole.Candidate , node.Role);
            SendHeartBeat(node , node2Id , node.CurrentTerm + 1);
            await Task.Delay(DatabaseCommitBufferPeriod);
            Assert.Equal(NodeRole.Follower , node.Role);

            node.SignalStop();
            await nodeStart;
        }

        async Task PerformTestOnLeaderNode()
        {
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");
            TaskCompletionSource nodeBecomeLeaderTcs = new  TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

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
            await Task.Delay(DatabaseCommitBufferPeriod);
            Assert.Equal(NodeRole.Follower , node.Role);

            node.SignalStop();
            await nodeStart;
        }
    }
}
