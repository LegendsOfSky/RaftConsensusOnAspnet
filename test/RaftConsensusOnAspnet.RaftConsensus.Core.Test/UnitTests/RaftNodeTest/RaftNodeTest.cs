using System.Diagnostics;
using RaftConsensusOnAspnet.RaftConsensus.Core.Dtos.InterNodeMessages;
using RaftConsensusOnAspnet.RaftConsensus.Core.Miscs;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;
using RaftConsensusOnAspnet.RaftConsensus.Core.Test.Fakes.Data;
using RaftConsensusOnAspnet.RaftConsensus.Core.Test.TestHelpers;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests.RaftNodeTest;

public class RaftNodeTest
{
    protected const int DatabaseCommitBufferPeriod = 200;
    protected const int ExtendedPeriod = 500;
    protected const int MaxTimeDeviation = 500;
    protected const int OvertimeFactor = 2;
    protected const int RegularTestTimeout = 1000;
    protected const int TestEvaluateWindow = 100;
    protected const string OverTimeMessage = "Test overtime";

    protected readonly ITestOutputHelper testOutput;


    public RaftNodeTest(ITestOutputHelper testOutputIn)
    {
        testOutput = testOutputIn;
    }


    protected static Func<Guid , Guid , int , IReadOnlyList<LogEntry> , IReadOnlyDictionary<Guid , int> , Task>
        CreateAppendEntriesToOtherNodesWithAlwaysSuccessFunction(
            RaftNode node , Guid[] replierIds ,
            Func<Guid , Guid , int , IReadOnlyList<LogEntry> , IReadOnlyDictionary<Guid , int> , Task>? preAppendCallbackFunction ,
            Func<Guid , Guid , int , IReadOnlyList<LogEntry> , IReadOnlyDictionary<Guid , int> , Task>? postAppendCallbackFunction)
        => async (requestId ,  requesterId ,  commitIndex ,  logEntries ,  nextIndexes) =>
        {
            if (preAppendCallbackFunction is not null)
                await preAppendCallbackFunction.Invoke(requestId , requesterId , commitIndex , logEntries , nextIndexes);

            AppendEntriesReply replyTemplate = new AppendEntriesReply
            {
                RequestId = requestId ,
                ReplierTerm = node.CurrentTerm ,
                ReceiverId = node.NodeId ,

                AppendSuccess = true ,
                MatchIndex = logEntries.Count - 1 ,
            };
            foreach (Guid replierId in replierIds)
                await node.AppendEntriesReplyChannelWriter.WriteAsync(replyTemplate with { ReplierId = replierId });

            if (postAppendCallbackFunction is not null)
                await postAppendCallbackFunction.Invoke(requestId , requesterId , commitIndex , logEntries , nextIndexes);
        };

    protected static Func<Guid , Guid , int , IReadOnlyList<LogEntry> , IReadOnlyDictionary<Guid , int> , Task>
        CreateAppendEntriesToOtherNodesFunction(
            RaftNode node , Guid[] replierIds , Func<Task<bool>> isAppendSuccessCallbackFunction ,
            Func<Guid , Guid , int , IReadOnlyList<LogEntry> , IReadOnlyDictionary<Guid , int> , Task>? preAppendCallbackFunction ,
            Func<Guid , Guid , int , IReadOnlyList<LogEntry> , IReadOnlyDictionary<Guid , int> , Task>? postAppendCallbackFunction)
        => async (requestId ,  requesterId ,  commitIndex ,  logEntries ,  nextIndexes) =>
        {
            if (preAppendCallbackFunction is not null)
                await preAppendCallbackFunction.Invoke(requestId , requesterId , commitIndex , logEntries , nextIndexes);

            AppendEntriesReply replyTemplate = new AppendEntriesReply
            {
                RequestId = requestId ,
                ReplierTerm = node.CurrentTerm ,
                ReceiverId = node.NodeId ,

                AppendSuccess = await isAppendSuccessCallbackFunction.Invoke() ,
                MatchIndex = logEntries.Count - 1 ,
            };
            foreach (Guid replierId in replierIds)
                await node.AppendEntriesReplyChannelWriter.WriteAsync(replyTemplate with { ReplierId = replierId });

            if (postAppendCallbackFunction is not null)
                await postAppendCallbackFunction.Invoke(requestId , requesterId , commitIndex , logEntries , nextIndexes);
        };

    protected static Func<Guid , Guid , int , int , Task> CreateSendVoteRequestToOtherNodesWithAlwaysRejectedFunction(
        RaftNode node , Guid[] replierIds ,
        Func<Guid , Guid , int , int , Task>? preAppendCallbackFunction , Func<Guid , Guid , int , int , Task>? postAppendCallbackFunction)
        => async (requestId ,  requesterId ,  lastLogIndex ,  lastLogTerm) =>
        {
            if (preAppendCallbackFunction is not null)
                await preAppendCallbackFunction.Invoke(requestId , requesterId , lastLogIndex , lastLogTerm);

            VoteRequestReply replyTemplate = new VoteRequestReply
            {
                RequestId = requestId ,
                ReplierTerm = node.CurrentTerm ,
                ReceiverId = node.NodeId ,
                TermOfRequest = node.CurrentTerm ,
                VoteGranted = false ,
            };
            foreach (Guid replierId in replierIds)
                await node.VoteRequestReplyChannelWriter.WriteAsync(replyTemplate with { ReplierId = replierId });

            if (postAppendCallbackFunction is not null)
                await postAppendCallbackFunction.Invoke(requestId , requesterId , lastLogIndex , lastLogTerm);
        };

    protected static Func<Guid , Guid , int , int , Task> CreateSendVoteRequestToOtherNodesWithAlwaysSuccessFunction(
        RaftNode node , Guid[] replierIds ,
        Func<Guid , Guid , int , int , Task>? preAppendCallbackFunction , Func<Guid , Guid , int , int , Task>? postAppendCallbackFunction)
        => async (requestId ,  requesterId ,  lastLogIndex ,  lastLogTerm) =>
        {
            if (preAppendCallbackFunction is not null)
                await preAppendCallbackFunction.Invoke(requestId , requesterId , lastLogIndex , lastLogTerm);

            VoteRequestReply replyTemplate = new VoteRequestReply
            {
                RequestId = requestId ,
                ReplierTerm = node.CurrentTerm ,
                ReceiverId = node.NodeId ,
                TermOfRequest = node.CurrentTerm ,
                VoteGranted = true ,
            };
            foreach (Guid replierId in replierIds)
                await node.VoteRequestReplyChannelWriter.WriteAsync(replyTemplate with { ReplierId = replierId });

            if (postAppendCallbackFunction is not null)
                await postAppendCallbackFunction.Invoke(requestId , requesterId , lastLogIndex , lastLogTerm);
        };

    protected static RaftNode CreateBlankTestNode(Guid nodeId , int nodeCount , int electionTimeoutInterval , int heartBeatInterval ,
                                                  TraceListener[] standardTraceListeners , TraceListener[] debugTraceListeners)
        => CreateBlankTestNode(
                nodeId , nodeCount , electionTimeoutInterval , heartBeatInterval   ,
                new FakeLogEntriesToxicStorage(nodeId , standardTraceListeners , debugTraceListeners) ,
                new FakeRaftNodeMetadataToxicStorage(nodeId , standardTraceListeners , debugTraceListeners) , standardTraceListeners , debugTraceListeners
            );

    protected static RaftNode CreateBlankTestNode(Guid nodeId , int nodeCount , int electionTimeoutInterval , int heartBeatInterval ,
                                                  FakeLogEntriesToxicStorage logEntriesStorage , FakeRaftNodeMetadataToxicStorage raftMetadataStorage ,
                                                  TraceListener[] standardTraceListeners , TraceListener[] debugTraceListeners)
        => new RaftNode(
                new RaftNodeOptions
                {
                    NodeId = nodeId ,
                    ElectionTimeOutInterval = electionTimeoutInterval ,
                    HeartBeatInterval = heartBeatInterval ,
                    NodeCount = nodeCount ,
                    RemoveExistData = true ,
                    CustomLogEntriesPersistentStorage = logEntriesStorage ,
                    CustomRaftNodeMetadataPersistentStorage = raftMetadataStorage ,
                } ,
                new RaftNodeTraces
                {
                    StandardTraceListeners = standardTraceListeners ,
                    DebugTraceListeners = debugTraceListeners ,
                }
            );

    /// <remarks> <b>REMARKS:</b> keep existing data. </remarks>
    protected static RaftNode RecreateTestNode(Guid nodeId , int nodeCount , int electionTimeoutInterval , int heartBeatInterval ,
                                               FakeLogEntriesToxicStorage logEntriesStorage , FakeRaftNodeMetadataToxicStorage raftMetadataStorage ,
                                               TraceListener[] standardTraceListeners , TraceListener[] debugTraceListeners)
        => new RaftNode(
                new RaftNodeOptions
                {
                    NodeId = nodeId ,
                    ElectionTimeOutInterval = electionTimeoutInterval ,
                    HeartBeatInterval = heartBeatInterval ,
                    NodeCount = nodeCount ,
                    RemoveExistData = false ,
                    CustomLogEntriesPersistentStorage = logEntriesStorage ,
                    CustomRaftNodeMetadataPersistentStorage = raftMetadataStorage ,
                } ,
                new RaftNodeTraces
                {
                    StandardTraceListeners = standardTraceListeners ,
                    DebugTraceListeners = debugTraceListeners ,
                }
            );

    /// <summary> Sends heart beat signal only via append entries RPC with no content. </summary>
    /// <remarks> <b>REMARKS:</b> It mimics heart beat signal under ideal cases. </remarks>
    protected static AppendEntriesReply SendHeartBeat(RaftNode node , Guid requesterId , int term)
        => node.HandleAppendEntries(
                new AppendEntriesArgs
                {
                    RequesterId = requesterId ,
                    RequesterTerm = term ,
                    ReceiverId = node.NodeId ,

                    LeaderCommit     = node.LogEntries.Count - 1 ,
                    PreviousLogIndex = node.LogEntries.Count - 1 ,
                    PreviousLogTerm  = node.LogEntries[^1].Term ,
                    Entries = [] ,
                }
            );

    protected void InitTraces(string testName , string? parameter , out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners)
    {
        string fileName = $"{testName}{(parameter is null ? "" : $"_{parameter}")}.log";
        standardTraceListeners =
        [
            new AlignedTraceListener($"logs/{fileName}") ,
        ];
        debugTraceListeners =
        [
            new XUnitTraceListener(testOutput) ,
            new AlignedTraceListener($"debug/{fileName}") ,
        ];
    }

    protected void InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners)
    {
        standardTraceListeners = [];
        debugTraceListeners = [new XUnitTraceListener(testOutput)];
    }
}
