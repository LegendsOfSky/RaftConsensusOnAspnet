namespace RaftConsensusOnAspnet.RaftConsensus.Core.Interfaces;

public interface ILogEntriesPersistentStorage : IList<ILogEntry> , IReadOnlyList<ILogEntry>
{
    public new ILogEntry this[int index] { get; }
    public new int Count { get; }


    public void AddRange(IReadOnlyList<ILogEntry> newEntries);
    public bool TryOverrideEntriesStartFromAndEraseFutureEntries(IReadOnlyList<ILogEntry> entriesToAppend , int startIndex);
    public void RemoveExistingData();
    public void RemoveRange(int start , int count);
}
