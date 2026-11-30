using System.Diagnostics;
using RaftConsensusOnAspnet.RaftConsensus.Core.Interfaces;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.Fakes.Data;

public class FakeRaftNodeMetadataToxicStorage : ToxicStorageBase , IRaftNodeMetadataPersistentStorage
{
    public int CurrentTerm
    {
        get
        {
            if (!FirstDataClearInfo.DataCleared)
                FirstDataClearInfo.NonDataClearMethodCallsBefore++;

            ThrowAndTraceIfCorrupted();
            WaitForProcessingDelay();
            return field;
        }
        set
        {
            if (!FirstDataClearInfo.DataCleared)
                FirstDataClearInfo.NonDataClearMethodCallsBefore++;

            ThrowAndTraceIfCorrupted();
            WaitForProcessingDelay();
            ThrowAndTraceIfUncommittable();
            field = value;
        }
    }
    public bool RemovedExistingData => FirstDataClearInfo == (0 , true);
    public (Guid VoteFor , int TermOfVote) VoteInfo
    {
        get
        {
            if (!FirstDataClearInfo.DataCleared)
                FirstDataClearInfo.NonDataClearMethodCallsBefore++;

            ThrowAndTraceIfCorrupted();
            return field;
        }
        set
        {
            if (!FirstDataClearInfo.DataCleared)
                FirstDataClearInfo.NonDataClearMethodCallsBefore++;

            ThrowAndTraceIfCorrupted();
            WaitForProcessingDelay();
            ThrowAndTraceIfUncommittable();
            field = value;
        }
    }

    private (int NonDataClearMethodCallsBefore , bool DataCleared) FirstDataClearInfo;


    public FakeRaftNodeMetadataToxicStorage(
        Guid nodeId , IEnumerable<TraceListener>? standardTraceListenersIn = null , IEnumerable<TraceListener>? debugTraceListenersIn = null)
    {
        FirstDataClearInfo = (0 , false);

        /* Setup logging */
        standardTrace = new TraceSource($"{"LogEntry",-12}.{nodeId}" , SourceLevels.All);  // <--+-< standard trace
        standardTrace.Listeners.Clear();                                                   //    |
        foreach (TraceListener listener in standardTraceListenersIn ?? [])                 //    |
            standardTrace.Listeners.Add(listener);  // <-----------------------------------------+
        debugTrace = new TraceSource($"{"LogEntry",-12}.{nodeId}" , SourceLevels.All);  // <--+-< debug trace
        debugTrace.Listeners.Clear();                                                   //    |
        foreach (TraceListener listener in debugTraceListenersIn ?? [])                 //    |
            debugTrace.Listeners.Add(listener);  // <-----------------------------------------+
    }


    public void RemoveExistingData()
    {
        FirstDataClearInfo.DataCleared = true;

        ThrowAndTraceIfCorrupted();
        WaitForProcessingDelay();
        ThrowAndTraceIfUncommittable();

        CurrentTerm = 0;
        VoteInfo = (Guid.Empty , 0);
    }
}
