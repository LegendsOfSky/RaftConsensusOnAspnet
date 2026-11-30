using System.Diagnostics;
using System.Threading.Channels;
using RaftConsensusOnAspnet.RaftConsensus.Core.Dtos.InterNodeMessages;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests;

[Collection(nameof(RaftNodeTest_Base))]
[CollectionDefinition("Base test for RaftConsensusOnAspnet.RaftConsensus.Core.RaftNode")]
public class RaftNodeTest_Base : RaftNodeTest
{
    private const string InitialGuidFragment = "246b99fd";


    public RaftNodeTest_Base(ITestOutputHelper testOutputIn) : base(testOutputIn) { }


    #region Candidate Node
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
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            TaskCompletionSource nodeBecomeCandidateTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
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
            Assert.Equal(NodeRole.Follower , node.Role);

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task CandidateRole_ReceiveReplyFromHigherTerm_BecomeFollower()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = int.MaxValue;
        const string SecondGuidFragment = "a29c";

        Task completeTask;
        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 2 + ExtendedPeriod) * 2 * OvertimeFactor , TestContext.Current.CancellationToken);

        Task testWithVoteRejected = PerformTest(true);
        completeTask = await Task.WhenAny(waitUnitTestTimeout , testWithVoteRejected);
        Assert.True(testWithVoteRejected == completeTask , OverTimeMessage);
        await testWithVoteRejected;

        Task testWithVoteGranted = PerformTest(false);
        completeTask = await Task.WhenAny(waitUnitTestTimeout , testWithVoteGranted);
        Assert.True(testWithVoteGranted == completeTask , OverTimeMessage);
        await testWithVoteGranted;

        return;


        async Task PerformTest(bool voteGranted)
        {
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Channel<bool> eventNotifyChannel = Channel.CreateUnbounded<bool>();

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendAppendEntriesRequestsToOtherNodes += (_ , _ , _ , _ , _) => Task.CompletedTask;
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(
                    node , [] , async (requestId , _ , _ , _) =>
                    {
                        await eventNotifyChannel.Writer.WriteAsync(true);
                        await Task.Delay(TestEvaluateWindow);
                        VoteRequestReply replyTemplate = new VoteRequestReply
                        {
                            RequestId = requestId ,
                            ReplierTerm = node.CurrentTerm + 1 ,
                            ReceiverId = node.NodeId ,
                            TermOfRequest = node.CurrentTerm ,
                            VoteGranted = voteGranted ,
                        };
                        await node.VoteRequestReplyChannelWriter.WriteAsync(replyTemplate with { ReplierId = node2Id });
                        await Task.Delay(TestEvaluateWindow);
                        await eventNotifyChannel.Writer.WriteAsync(true);
                    } , null
                );

            Task nodeStart = node.StartAsync();
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Candidate , node.Role);
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Follower , node.Role);

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task CandidateRole_ReceiveReplyFromLowerTerm_IgnoreLowerTermReply()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = int.MaxValue;
        const string SecondGuidFragment = "255e";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 2 + ExtendedPeriod) * OvertimeFactor , TestContext.Current.CancellationToken);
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
            Guid node4Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000004");
            Guid node5Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000005");
            Channel<bool> eventNotifyChannel = Channel.CreateUnbounded<bool>();

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 5 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendAppendEntriesRequestsToOtherNodes += async (_ , _ , _ , _ , _) => await eventNotifyChannel.Writer.WriteAsync(true);
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(
                    node , [node2Id , node3Id] ,
                    async (requestId , _ , _ , _) =>
                    {
                        await eventNotifyChannel.Writer.WriteAsync(true);
                        await Task.Delay(TestEvaluateWindow);
                        VoteRequestReply replyTemplate = new VoteRequestReply
                        {
                            RequestId = requestId ,
                            ReplierTerm = node.CurrentTerm - 1 ,
                            ReceiverId = node.NodeId ,
                            TermOfRequest = node.CurrentTerm ,
                            VoteGranted = true ,
                        };
                        await node.VoteRequestReplyChannelWriter.WriteAsync(replyTemplate with { ReplierId = node4Id });
                        await node.VoteRequestReplyChannelWriter.WriteAsync(replyTemplate with { ReplierId = node5Id });
                        await Task.Delay(TestEvaluateWindow);
                        await eventNotifyChannel.Writer.WriteAsync(true);
                        await Task.Delay(TestEvaluateWindow);
                    } ,
                    async (_ , _ , _ , _) =>
                    {
                        await Task.Delay(TestEvaluateWindow);
                        await eventNotifyChannel.Writer.WriteAsync(true);
                    }
                );

            Task nodeStart = node.StartAsync();
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Candidate , node.Role);
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Candidate , node.Role);
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Leader , node.Role);

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task CandidateRole_NonCurrentReplyReceived_IgnoreNonCurrentReply()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = int.MaxValue;
        const string SecondGuidFragment = "255e";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 2 + ExtendedPeriod) * OvertimeFactor , TestContext.Current.CancellationToken);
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
            Guid node4Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000004");
            Guid node5Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000005");
            Channel<bool> eventNotifyChannel = Channel.CreateUnbounded<bool>();

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 5 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendAppendEntriesRequestsToOtherNodes += async (_ , _ , _ , _ , _) => await eventNotifyChannel.Writer.WriteAsync(true);
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(
                    node , [node2Id , node3Id] ,
                    async (_ , _ , _ , _) =>
                    {
                        await eventNotifyChannel.Writer.WriteAsync(true);
                        await Task.Delay(TestEvaluateWindow);
                        VoteRequestReply replyTemplate = new VoteRequestReply
                        {
                            RequestId = Guid.NewGuid() ,
                            ReplierTerm = node.CurrentTerm ,
                            ReceiverId = node.NodeId ,
                            TermOfRequest = node.CurrentTerm ,
                            VoteGranted = true ,
                        };
                        await node.VoteRequestReplyChannelWriter.WriteAsync(replyTemplate with { ReplierId = node4Id });
                        await node.VoteRequestReplyChannelWriter.WriteAsync(replyTemplate with { ReplierId = node5Id });
                        await Task.Delay(TestEvaluateWindow);
                        await eventNotifyChannel.Writer.WriteAsync(true);
                        await Task.Delay(TestEvaluateWindow);
                    } ,
                    async (_ , _ , _ , _) =>
                    {
                        await Task.Delay(TestEvaluateWindow);
                        await eventNotifyChannel.Writer.WriteAsync(true);
                    }
                );

            Task nodeStart = node.StartAsync();
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Candidate , node.Role);
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Candidate , node.Role);
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Leader , node.Role);

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task CandidateRole_NullSendVoteRequestToOtherNodes_ThrowArgumentNullException()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = int.MaxValue;
        const string SecondGuidFragment = "db1a";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 2 + ExtendedPeriod) * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 5 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            await Assert.ThrowsAsync<ArgumentNullException>(node.StartAsync);
        }
    }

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
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");
            Channel<bool> eventNotifyChannel = Channel.CreateUnbounded<bool>();

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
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

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task CandidateRole_WhenAllVoteRejected_StartNewElection()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = int.MaxValue;
        const string SecondGuidFragment = "b67a";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 3 + ExtendedPeriod) * OvertimeFactor , TestContext.Current.CancellationToken);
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
            Channel<bool> eventNotifyChannel = Channel.CreateUnbounded<bool>();

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysRejectedFunction(
                    node , [node2Id , node3Id] , async (_ , _ , _ , _) => await eventNotifyChannel.Writer.WriteAsync(true) , null
                );

            Task nodeStart = node.StartAsync();
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Candidate , node.Role);
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Candidate , node.Role);

            node.SignalStop();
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
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");
            Channel<bool> eventNotifyChannel = Channel.CreateUnbounded<bool>();

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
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

            node.SignalStop();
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
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Channel<bool> eventNotifyChannel = Channel.CreateUnbounded<bool>();

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 5 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(
                    node , [node2Id] , async (_ , _ , _ , _) => await eventNotifyChannel.Writer.WriteAsync(true) , null
                );

            Task nodeStart = node.StartAsync();
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Candidate , node.Role);
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Candidate , node.Role);

            node.SignalStop();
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
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Channel<bool> eventNotifyChannel = Channel.CreateUnbounded<bool>();

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 5 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += async Task (_ , _ , _ , _) => await eventNotifyChannel.Writer.WriteAsync(true);

            Task nodeStart = node.StartAsync();
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Candidate , node.Role);
            await eventNotifyChannel.Reader.ReadAsync();
            Assert.Equal(NodeRole.Candidate , node.Role);

            node.SignalStop();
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
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");
            TaskCompletionSource appendEntriesRequestSentTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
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

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task LeaderRole_NonCurrentReplyReceived_IgnoreNonCurrentReply()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = 500;
        const string SecondGuidFragment = "2eac";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 2 + HeartBeatInterval * 3 + ExtendedPeriod) * OvertimeFactor , TestContext.Current.CancellationToken);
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
            Channel<int> commitIndexChannel = Channel.CreateUnbounded<int>();

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , int.MaxValue , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendAppendEntriesRequestsToOtherNodes += CreateAppendEntriesToOtherNodesWithAlwaysSuccessFunction(
                    node , [] , async Task (_ , _ , commitIndex , logEntries , _) =>
                    {
                        AppendEntriesReply replyTemplate = new AppendEntriesReply
                        {
                            RequestId = Guid.NewGuid() ,
                            ReplierTerm = node.CurrentTerm ,
                            ReceiverId = node.NodeId ,

                            AppendSuccess = true ,
                            MatchIndex = logEntries.Count - 1,
                        };
                        await node.AppendEntriesReplyChannelWriter.WriteAsync(replyTemplate with { ReplierId = node2Id });
                        await node.AppendEntriesReplyChannelWriter.WriteAsync(replyTemplate with { ReplierId = node3Id });
                        await Task.Delay(TestEvaluateWindow);
                        await commitIndexChannel.Writer.WriteAsync(commitIndex);
                    } , null
                );
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(node , [node2Id , node3Id] , null , null);

            Task nodeStart = node.StartAsync();
            AppendEntriesReply reply = node.HandleAppendEntries(new AppendEntriesArgs
            {
                RequesterId = node2Id ,
                ReceiverId = node.NodeId ,
                RequesterTerm = 1 ,

                PreviousLogIndex = 0 ,
                PreviousLogTerm = 0 ,
                LeaderCommit = 0 ,
                Entries = [new LogEntry()] ,
            });
            Assert.True(reply.AppendSuccess , "Expect node to append test entries successful, but failed.");
            node.SetElectionTimeoutInterval(ElectionTimeoutInterval);
            int initialCommitIndex = await commitIndexChannel.Reader.ReadAsync();
            Assert.Equal(initialCommitIndex , await commitIndexChannel.Reader.ReadAsync());

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task LeaderRole_NullSendAppendEntriesRequestsToOtherNodes_ThrowArgumentNullException()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = int.MaxValue;
        const string SecondGuidFragment = "8ba5";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 2 + ExtendedPeriod) * OvertimeFactor , TestContext.Current.CancellationToken);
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
            RaftNode node = CreateBlankTestNode(node1Id , 5 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(node , [node2Id , node3Id] , null , null);

            await Assert.ThrowsAsync<ArgumentNullException>(node.StartAsync);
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

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");
            Channel<bool> appendRequestSuccessOrNot = Channel.CreateUnbounded<bool>();
            Channel<IReadOnlyDictionary<Guid , int>> nextIndexesFromNode = Channel.CreateUnbounded<IReadOnlyDictionary<Guid , int>>();

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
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

            node.SignalStop();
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
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            Channel<int> commitIndexChannel = Channel.CreateUnbounded<int>();
            node.SendAppendEntriesRequestsToOtherNodes += CreateAppendEntriesToOtherNodesWithAlwaysSuccessFunction(
                    node , [node2Id , node3Id] , async Task (_ ,  _ ,  commitIndex ,  _ ,  _) => await commitIndexChannel.Writer.WriteAsync(commitIndex) , null
                );
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(node , [node2Id , node3Id] , null , null);

            Task nodeStart = node.StartAsync();
            AppendEntriesReply appendEntriesReply = node.HandleAppendEntries(
                    new AppendEntriesArgs
                    {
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
            node.SignalStop();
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
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            Guid node3Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000003");
            Channel<int> commitIndexChannel = Channel.CreateUnbounded<int>();

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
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

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task LeaderRole_ReceivedReplyWithInvalidMatchIndex_LeaderCommitShouldNotConsiderInvalidMatchIndex()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = 500;
        const string SecondGuidFragment = "0466";

        Task waitUnitTestTimeout = Task.Delay(
                (ElectionTimeoutInterval * 2 + HeartBeatInterval * 3 + ExtendedPeriod) * OvertimeFactor ,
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
            Channel<int> commitIndexChannel = Channel.CreateUnbounded<int>();

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , int.MaxValue , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendAppendEntriesRequestsToOtherNodes += CreateAppendEntriesToOtherNodesWithAlwaysSuccessFunction(
                    node , [] , async Task (requestId , _ , commitIndex , logEntries , _) =>
                    {
                        AppendEntriesReply replyTemplate = new AppendEntriesReply
                        {
                            RequestId = requestId ,
                            ReplierTerm = node.CurrentTerm ,
                            ReceiverId = node.NodeId ,

                            AppendSuccess = true ,
                            MatchIndex = logEntries.Count ,
                        };
                        await node.AppendEntriesReplyChannelWriter.WriteAsync(replyTemplate with { ReplierId = node2Id });
                        await node.AppendEntriesReplyChannelWriter.WriteAsync(replyTemplate with { ReplierId = node3Id });
                        await Task.Delay(TestEvaluateWindow);
                        await commitIndexChannel.Writer.WriteAsync(commitIndex);
                    } , null
                );
            node.SendVoteRequestToOtherNodes += CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(node , [node2Id , node3Id] , null , null);

            Task nodeStart = node.StartAsync();
            AppendEntriesReply reply = node.HandleAppendEntries(new AppendEntriesArgs
            {
                RequesterId = node2Id ,
                ReceiverId = node.NodeId ,
                RequesterTerm = 1 ,

                PreviousLogIndex = 0 ,
                PreviousLogTerm = 0 ,
                LeaderCommit = 0 ,
                Entries = [new LogEntry()] ,
            });
            Assert.True(reply.AppendSuccess , "Expect node to append test entries successful, but failed.");
            node.SetElectionTimeoutInterval(ElectionTimeoutInterval);
            int initialCommitIndex = await commitIndexChannel.Reader.ReadAsync();
            Assert.Equal(initialCommitIndex , await commitIndexChannel.Reader.ReadAsync());

            node.SignalStop();
            await nodeStart;
        }
    }
    #endregion

    #region Properties
    [Fact]
    private async Task Property_NodeIdToDebugPos_ChangeWhenRaftStart_ThrowsInvalidOperationException()
    {
        const string SecondGuidFragment = "79ae";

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
            Task nodeStart = node.StartAsync();
            Assert.Throws<InvalidOperationException>(
                    () => node.NodeIdToDebugPos = []
                );
            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task Property_SendAppendEntriesRequestsToOtherNodes_ChangeWhenRaftStart_ThrowsInvalidOperationException()
    {
        const string SecondGuidFragment = "9bfc";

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
            Task nodeStart = node.StartAsync();
            Assert.Throws<InvalidOperationException>(
                    () => node.SendAppendEntriesRequestsToOtherNodes += (_ , _ , _ , _ , _) => Task.CompletedTask
                );
            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task Property_SendVoteRequestToOtherNodes_ChangeWhenRaftStart_ThrowsInvalidOperationException()
    {
        const string SecondGuidFragment = "4821";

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
            Task nodeStart = node.StartAsync();
            Assert.Throws<InvalidOperationException>(
                    () => node.SendVoteRequestToOtherNodes += (_ , _ , _ , _) => Task.CompletedTask
                );
            node.SignalStop();
            await nodeStart;
        }
    }
    #endregion
}
