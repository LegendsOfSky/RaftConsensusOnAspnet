using System.Diagnostics;
using RaftConsensusOnAspnet.RaftConsensus.Core.Dtos.InterNodeMessages;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;
using RaftConsensusOnAspnet.RaftConsensus.Core.Test.Fakes.Data;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests;

public class RaftNodeTest_GetValue : RaftNodeTest
{
    private const string InitialGuidFragment = "4eb97356";


    public RaftNodeTest_GetValue(ITestOutputHelper testOutputIn) : base(testOutputIn) { }


    [Fact]
    private async Task GetValue_GetNonExistKeyValue_GetValueFailed()
    {
        const string SecondGuidFragment = "9957";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            const string LogEntryKey = "test";

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            FakeLogEntriesToxicStorage logEntryStorage = new FakeLogEntriesToxicStorage(node1Id , standardTraceListeners , debugTraceListeners);
            FakeRaftNodeMetadataToxicStorage metadataStorage = new FakeRaftNodeMetadataToxicStorage(node1Id , standardTraceListeners , debugTraceListeners);
            RaftNode node = new RaftNode(
                    new RaftNodeOptions
                    {
                        NodeId = node1Id ,
                        ElectionTimeOutInterval = int.MaxValue ,
                        HeartBeatInterval = int.MaxValue ,
                        NodeCount = 3 ,
                        RemoveExistData = false ,
                        CustomLogEntriesPersistentStorage = logEntryStorage ,
                        CustomRaftNodeMetadataPersistentStorage = metadataStorage ,
                    } ,
                    new RaftNodeTraces
                    {
                        StandardTraceListeners = standardTraceListeners ,
                        DebugTraceListeners = debugTraceListeners ,
                    }
                );
            Task nodeStart = node.StartAsync();
            node.SignalStop();
            await nodeStart;

            (bool success, bool? valueDeleted, object? value) = node.GetValue(LogEntryKey);
            Assert.False(success , "Expect get value success.");
            Assert.Null(valueDeleted);
            Assert.Null(value);
        }
    }

    [Fact]
    private async Task GetValue_GetExistKeyValue_GetValueSuccessWithKeyFound()
    {
        const string SecondGuidFragment = "4750";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            const string LogEntryKey = "test";
            const int LogEntryValue = 1;

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            FakeLogEntriesToxicStorage logEntryStorage = new FakeLogEntriesToxicStorage(node1Id , standardTraceListeners , debugTraceListeners);
            FakeRaftNodeMetadataToxicStorage metadataStorage = new FakeRaftNodeMetadataToxicStorage(node1Id , standardTraceListeners , debugTraceListeners);
            RaftNode node = new RaftNode(
                    new RaftNodeOptions
                    {
                        NodeId = node1Id ,
                        ElectionTimeOutInterval = int.MaxValue ,
                        HeartBeatInterval = int.MaxValue ,
                        NodeCount = 3 ,
                        RemoveExistData = false ,
                        CustomLogEntriesPersistentStorage = logEntryStorage ,
                        CustomRaftNodeMetadataPersistentStorage = metadataStorage ,
                    } ,
                    new RaftNodeTraces
                    {
                        StandardTraceListeners = standardTraceListeners ,
                        DebugTraceListeners = debugTraceListeners ,
                    }
                );
            Task nodeStart = node.StartAsync();
            node.HandleAppendEntries(new AppendEntriesArgs
                {
                    ReceiverId = node.NodeId ,
                    RequesterId = node2Id ,
                    RequesterTerm = int.MaxValue ,
                    RequestId = Guid.NewGuid(),

                    Entries = [
                        new Int32LogEntry(1 , LogEntryOperation.Put , LogEntryKey , LogEntryValue) ,
                    ] ,
                    LeaderCommit = 1 ,
                    PreviousLogIndex = 0 ,
                    PreviousLogTerm = 0 ,
                });
            node.SignalStop();
            await nodeStart;

            (bool success, bool? valueDeleted, object? value) = node.GetValue(LogEntryKey);
            Assert.True(success , "Expect get value success.");
            Assert.False(valueDeleted , "Expect value not deleted.");
            Assert.Equal(LogEntryValue , value);
        }
    }

    [Fact]
    private async Task GetValue_GetDeletedKeyValue_GetValueSuccessWithValueDeleted()
    {
        const string SecondGuidFragment = "a629";

        Task waitUnitTestTimeout = Task.Delay(RegularTestTimeout * OvertimeFactor , TestContext.Current.CancellationToken);
        Task test = PerformTest();
        Task completeTask = await Task.WhenAny(waitUnitTestTimeout , test);
        Assert.True(test == completeTask , OverTimeMessage);
        await test;
        return;


        async Task PerformTest()
        {
            const string LogEntryKey = "test";
            const int LogEntryValue = 1;

            Guid node1Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000001");
            Guid node2Id = Guid.Parse($"{InitialGuidFragment}-{SecondGuidFragment}-0000-0000-000000000002");

            InitInMemoryTrace(out TraceListener[] standardTraceListeners , out TraceListener[] debugTraceListeners);
            FakeLogEntriesToxicStorage logEntryStorage = new FakeLogEntriesToxicStorage(node1Id , standardTraceListeners , debugTraceListeners);
            FakeRaftNodeMetadataToxicStorage metadataStorage = new FakeRaftNodeMetadataToxicStorage(node1Id , standardTraceListeners , debugTraceListeners);
            RaftNode node = new RaftNode(
                    new RaftNodeOptions
                    {
                        NodeId = node1Id ,
                        ElectionTimeOutInterval = int.MaxValue ,
                        HeartBeatInterval = int.MaxValue ,
                        NodeCount = 3 ,
                        RemoveExistData = false ,
                        CustomLogEntriesPersistentStorage = logEntryStorage ,
                        CustomRaftNodeMetadataPersistentStorage = metadataStorage ,
                    } ,
                    new RaftNodeTraces
                    {
                        StandardTraceListeners = standardTraceListeners ,
                        DebugTraceListeners = debugTraceListeners ,
                    }
                );
            Task nodeStart = node.StartAsync();
            node.HandleAppendEntries(new AppendEntriesArgs
                {
                    ReceiverId = node.NodeId ,
                    RequesterId = node2Id ,
                    RequesterTerm = int.MaxValue ,
                    RequestId = Guid.NewGuid(),

                    Entries = [
                        new Int32LogEntry(1 , LogEntryOperation.Put , LogEntryKey , LogEntryValue) ,
                        new Int32LogEntry(1 , LogEntryOperation.Delete , LogEntryKey , null) ,
                    ] ,
                    LeaderCommit = 2 ,
                    PreviousLogIndex = 0 ,
                    PreviousLogTerm = 0 ,
                });
            node.SignalStop();
            await nodeStart;

            (bool success, bool? valueDeleted, object? value) = node.GetValue(LogEntryKey);
            Assert.True(success , "Expect get value success.");
            Assert.True(valueDeleted , "Expect value deleted.");
            Assert.Null(value);
        }
    }
}
