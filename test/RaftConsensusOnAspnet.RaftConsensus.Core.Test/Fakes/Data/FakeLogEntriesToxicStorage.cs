using System.Collections;
using System.Diagnostics;
using RaftConsensusOnAspnet.RaftConsensus.Core.Interfaces;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.Fakes.Data;

public class FakeLogEntriesToxicStorage : ToxicStorageBase , ILogEntriesPersistentStorage
{
    public ILogEntry this[int index]
    {
        get
        {
            if (!FirstDataClearInfo.DataCleared)
                FirstDataClearInfo.NonDataClearMethodCallsBefore++;

            ThrowAndTraceIfCorrupted();
            WaitForProcessingDelay();
            return logEntries[index];
        }
        set => throw new NotSupportedException();
    }
    public int Count
    {
        get
        {
            if (!FirstDataClearInfo.DataCleared)
                FirstDataClearInfo.NonDataClearMethodCallsBefore++;

            ThrowAndTraceIfCorrupted();
            WaitForProcessingDelay();
            return logEntries.Count;
        }
    }
    /// <inheritdoc/>
    public bool IsReadOnly => false;
    public bool RemovedExistingData => FirstDataClearInfo == (0 , true);

    private readonly List<ILogEntry> logEntries;
    private (int NonDataClearMethodCallsBefore , bool DataCleared) FirstDataClearInfo;


    public FakeLogEntriesToxicStorage(
        Guid nodeId , IEnumerable<TraceListener>? standardTraceListenersIn = null , IEnumerable<TraceListener>? debugTraceListenersIn = null)
    {
        logEntries = [];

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


    #region Interface Implementations
    /// <inheritdoc/>
    public void Add(ILogEntry item) => AddRange([item]);

    public void AddRange(IReadOnlyList<ILogEntry> newEntries) => TryOverrideEntriesStartFromAndEraseFutureEntries(newEntries , logEntries.Count);

    /// <inheritdoc/>
    public void Clear() => TryOverrideEntriesStartFromAndEraseFutureEntries([] , 0);

    /// <inheritdoc/>
    public bool Contains(ILogEntry item)
    {
        if (!FirstDataClearInfo.DataCleared)
            FirstDataClearInfo.NonDataClearMethodCallsBefore++;

        ThrowAndTraceIfCorrupted();
        WaitForProcessingDelay();
        return logEntries.Contains(item);
    }

    /// <inheritdoc/>
    public void CopyTo(ILogEntry[] array , int arrayIndex)
    {
        if (!FirstDataClearInfo.DataCleared)
            FirstDataClearInfo.NonDataClearMethodCallsBefore++;

        ThrowAndTraceIfCorrupted();
        WaitForProcessingDelay();
        logEntries.CopyTo(array , arrayIndex);
    }

    /// <inheritdoc/>
    public IEnumerator<ILogEntry> GetEnumerator()
    {
        if (!FirstDataClearInfo.DataCleared)
            FirstDataClearInfo.NonDataClearMethodCallsBefore++;

        ThrowAndTraceIfCorrupted();
        WaitForProcessingDelay();
        return logEntries.GetEnumerator();
    }

    /// <inheritdoc/>
    IEnumerator IEnumerable.GetEnumerator()
    {
        if (!FirstDataClearInfo.DataCleared)
            FirstDataClearInfo.NonDataClearMethodCallsBefore++;

        ThrowAndTraceIfCorrupted();
        WaitForProcessingDelay();
        return logEntries.GetEnumerator();
    }

    /// <inheritdoc/>
    public int IndexOf(ILogEntry item)
    {
        if (!FirstDataClearInfo.DataCleared)
            FirstDataClearInfo.NonDataClearMethodCallsBefore++;

        try
        {
            ThrowAndTraceIfCorrupted();
            WaitForProcessingDelay();
            return logEntries.IndexOf(item);
        }
        catch (Exception) { return -1; }
    }

    /// <inheritdoc/>
    public void Insert(int index , ILogEntry item)
    {
        if (!FirstDataClearInfo.DataCleared)
            FirstDataClearInfo.NonDataClearMethodCallsBefore++;

        ThrowAndTraceIfCorrupted();
        WaitForProcessingDelay();
        ThrowAndTraceIfUncommittable();
        logEntries.Insert(index , item);
    }

    public bool TryOverrideEntriesStartFromAndEraseFutureEntries(IReadOnlyList<ILogEntry> entriesToAppend , int startIndex)
    {
        if (!FirstDataClearInfo.DataCleared)
            FirstDataClearInfo.NonDataClearMethodCallsBefore++;

        try
        {
            ThrowAndTraceIfCorrupted();
            WaitForProcessingDelay();
            ThrowAndTraceIfUncommittable();
            if (startIndex < logEntries.Count)
                RemoveRange(startIndex , logEntries.Count - startIndex);
            logEntries.AddRange(entriesToAppend);
            return true;
        }
        catch (Exception) { return false; }
    }

    /// <inheritdoc/>
    public bool Remove(ILogEntry item)
    {
        if (!FirstDataClearInfo.DataCleared)
            FirstDataClearInfo.NonDataClearMethodCallsBefore++;

        try
        {
            ThrowAndTraceIfCorrupted();
            WaitForProcessingDelay();
            ThrowAndTraceIfUncommittable();
            return !IsReadOnly && logEntries.Remove(item);
        }
        catch (Exception) { return false; }
    }

    /// <inheritdoc/>
    public void RemoveAt(int index) => RemoveRange(index , 1);

    public void RemoveExistingData()
    {
        FirstDataClearInfo.DataCleared = true;
        RemoveRange(0 , logEntries.Count);
    }

    public void RemoveRange(int start , int count)
    {
        if (!FirstDataClearInfo.DataCleared)
            FirstDataClearInfo.NonDataClearMethodCallsBefore++;

        try
        {
            ThrowAndTraceIfCorrupted();
            WaitForProcessingDelay();
            ThrowAndTraceIfUncommittable();
            logEntries.RemoveRange(start , count);
        }
        catch (Exception) { /* ignored */}
    }
    #endregion
}
