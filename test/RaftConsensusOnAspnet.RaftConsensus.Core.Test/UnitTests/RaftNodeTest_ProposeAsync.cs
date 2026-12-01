using System.Diagnostics;
using RaftConsensusOnAspnet.RaftConsensus.Core.Dtos.InterNodeMessages;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests;

public class RaftNodeTest_ProposeAsync : RaftNodeTest
{
    private const string InitialGuidFragment = "f2de0a00";


    public RaftNodeTest_ProposeAsync(ITestOutputHelper testOutputIn) : base(testOutputIn) { }


    [Fact]
    private async Task ProposeAsync_DeleteDeletedKey_ProposeSuccessWithFoundKeyExist()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = 500;
        const string SecondGuidFragment = "9957";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 2 + HeartBeatInterval * 2) * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            TaskCompletionSource becomeLeader = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += async (requestId , _ , _ , _) =>
            {
                await node.VoteRequestReplyChannelWriter.WriteAsync(new VoteRequestReply
                {
                    ReceiverId = node.NodeId ,
                    ReplierId = node2Id ,
                    RequestId = requestId ,
                    ReplierTerm = node.CurrentTerm ,
                    VoteGranted = true ,
                });
            };
            node.SendAppendEntriesRequestsToOtherNodes += async (requestId , _ , _ , _ , _) =>
            {
                becomeLeader.TrySetResult();
                await node.AppendEntriesReplyChannelWriter.WriteAsync(
                        new AppendEntriesReply
                        {
                            ReceiverId = node.NodeId ,
                            ReplierId = node2Id ,
                            RequestId = requestId ,
                            ReplierTerm = node.CurrentTerm ,
                            AppendSuccess = true ,
                            MatchIndex = node.LogEntries.Count - 1 ,
                        });
            };

            Task nodeStart = node.StartAsync();
            await becomeLeader.Task;
            await node.ProposeAsync(LogEntryOperation.Put , "test" , 1);
            await node.ProposeAsync(LogEntryOperation.Delete , "test" , null);
            (bool success, bool wrongNode, bool? keyFound) = await node.ProposeAsync(LogEntryOperation.Delete , "test" , null);
            Assert.False(success);
            Assert.False(wrongNode);
            Assert.False(keyFound);

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task ProposeAsync_DeleteExistingKey_ProposeSuccessWithFoundKeyExist()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = 500;
        const string SecondGuidFragment = "9957";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 2 + HeartBeatInterval * 2) * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            TaskCompletionSource becomeLeader = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += async (requestId , _ , _ , _) =>
            {
                await node.VoteRequestReplyChannelWriter.WriteAsync(new VoteRequestReply
                {
                    ReceiverId = node.NodeId ,
                    ReplierId = node2Id ,
                    RequestId = requestId ,
                    ReplierTerm = node.CurrentTerm ,
                    VoteGranted = true ,
                });
            };
            node.SendAppendEntriesRequestsToOtherNodes += async (requestId , _ , _ , _ , _) =>
            {
                becomeLeader.TrySetResult();
                await node.AppendEntriesReplyChannelWriter.WriteAsync(
                        new AppendEntriesReply
                        {
                            ReceiverId = node.NodeId ,
                            ReplierId = node2Id ,
                            RequestId = requestId ,
                            ReplierTerm = node.CurrentTerm ,
                            AppendSuccess = true ,
                            MatchIndex = node.LogEntries.Count - 1 ,
                        });
            };

            Task nodeStart = node.StartAsync();
            await becomeLeader.Task;
            await node.ProposeAsync(LogEntryOperation.Put , "test" , 1);
            (bool success, bool wrongNode, bool? keyFound) = await node.ProposeAsync(LogEntryOperation.Delete , "test" , null);
            Assert.True(success);
            Assert.False(wrongNode);
            Assert.True(keyFound);

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task ProposeAsync_DeleteNonExistKey_ProposeFailWithNoSuchKey()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = 500;
        const string SecondGuidFragment = "9957";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 2 + HeartBeatInterval * 2) * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            TaskCompletionSource becomeLeader = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += async (requestId , _ , _ , _) =>
            {
                await node.VoteRequestReplyChannelWriter.WriteAsync(new VoteRequestReply
                {
                    ReceiverId = node.NodeId ,
                    ReplierId = node2Id ,
                    RequestId = requestId ,
                    ReplierTerm = node.CurrentTerm ,
                    VoteGranted = true ,
                });
            };
            node.SendAppendEntriesRequestsToOtherNodes += (_ , _ , _ , _ , _) =>
            {
                becomeLeader.TrySetResult();
                return Task.CompletedTask;
            };

            Task nodeStart = node.StartAsync();
            await becomeLeader.Task;
            (bool success, bool wrongNode, bool? keyFound) = await node.ProposeAsync(LogEntryOperation.Delete , "test" , null);
            Assert.False(success);
            Assert.False(wrongNode);
            Assert.False(keyFound);

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task ProposeAsync_NodeBecomeFollowerBeforeLogCommit_ProposeFailWithWrongNode()
    {
        const int ElectionTimeoutInterval = 500;
        const int HeartBeatInterval = 500;
        const string SecondGuidFragment = "29e5";

        Task waitUnitTestTimeout = Task.Delay((ElectionTimeoutInterval * 2 + HeartBeatInterval * 2) * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            TaskCompletionSource becomeLeader = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , ElectionTimeoutInterval , HeartBeatInterval , standardTraceListeners , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += async (requestId , _ , _ , _) =>
            {
                await node.VoteRequestReplyChannelWriter.WriteAsync(new VoteRequestReply
                {
                    ReceiverId = node.NodeId ,
                    ReplierId = node2Id ,
                    RequestId = requestId ,
                    ReplierTerm = node.CurrentTerm ,
                    VoteGranted = true ,
                });
            };
            node.SendAppendEntriesRequestsToOtherNodes += (_ , _ , _ , _ , _) =>
            {
                becomeLeader.TrySetResult();
                return Task.CompletedTask;
            };

            Task nodeStart = node.StartAsync();
            await becomeLeader.Task;
            Task<(bool Success , bool WrongNode , bool? KeyFound)> propose = node.ProposeAsync(LogEntryOperation.Put , "test" , 1);
            await Task.Delay(TestEvaluateWindow);
            SendHeartBeat(node , node2Id , int.MaxValue);
            (bool success, bool wrongNode, bool? keyFound) = await propose;
            Assert.False(success);
            Assert.True(wrongNode);
            Assert.Null(keyFound);

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task ProposeAsync_NodeIsNotLeader_ProposeRejectedAdnReplyWrongNode()
    {
        const string SecondGuidFragment = "c322";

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
            (bool success, bool wrongNode, bool? keyFound) = await node.ProposeAsync(LogEntryOperation.Put , "test" , 1);
            Assert.False(success);
            Assert.True(wrongNode);
            Assert.Null(keyFound);

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task ProposeAsync_NoOperationInPropose_ProposeSuccessAndNullCheckExistResult()
    {
        const int ElectionTimeoutInterval = 500;
        const string SecondGuidFragment = "2beb";

        Task waitUnitTestTimeout = Task.Delay(ElectionTimeoutInterval * 2 * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            TaskCompletionSource becomeLeader = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , ElectionTimeoutInterval , int.MaxValue , standardTraceListeners , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += async (requestId , _ , _ , _) =>
            {
                await node.VoteRequestReplyChannelWriter.WriteAsync(new VoteRequestReply
                {
                    ReceiverId = node.NodeId ,
                    ReplierId = node2Id ,
                    RequestId = requestId ,
                    ReplierTerm = node.CurrentTerm ,
                    VoteGranted = true ,
                });
            };
            node.SendAppendEntriesRequestsToOtherNodes += (_ , _ , _ , _ , _) =>
            {
                becomeLeader.TrySetResult();
                return Task.CompletedTask;
            };

            Task nodeStart = node.StartAsync();
            await becomeLeader.Task;
            (bool success, bool wrongNode, bool? keyFound) = await node.ProposeAsync(LogEntryOperation.None , null , null);
            Assert.True(success);
            Assert.False(wrongNode);
            Assert.Null(keyFound);

            node.SignalStop();
            await nodeStart;
        }
    }

    [Fact]
    private async Task ProposeAsync_NoOperationWithDataInPropose_DataHasNoEffect()
    {
        const int ElectionTimeoutInterval = 500;
        const string SecondGuidFragment = "5ea5";

        Task waitUnitTestTimeout = Task.Delay(ElectionTimeoutInterval * 2 * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");
            TaskCompletionSource becomeLeader = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            RaftNode node = CreateBlankTestNode(node1Id , 3 , ElectionTimeoutInterval , int.MaxValue , standardTraceListeners , debugTraceListeners);
            node.SendVoteRequestToOtherNodes += async (requestId , _ , _ , _) =>
            {
                await node.VoteRequestReplyChannelWriter.WriteAsync(new VoteRequestReply
                {
                    ReceiverId = node.NodeId ,
                    ReplierId = node2Id ,
                    RequestId = requestId ,
                    ReplierTerm = node.CurrentTerm ,
                    VoteGranted = true ,
                });
            };
            node.SendAppendEntriesRequestsToOtherNodes += (_ , _ , _ , _ , _) =>
            {
                becomeLeader.TrySetResult();
                return Task.CompletedTask;
            };

            Task nodeStart = node.StartAsync();
            await becomeLeader.Task;
            (bool success, bool wrongNode, bool? keyFound) = await node.ProposeAsync(LogEntryOperation.None , "test" , 1);
            Assert.True(success);
            Assert.False(wrongNode);
            Assert.Null(keyFound);

            node.SignalStop();
            await nodeStart;
        }
    }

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
