namespace RaftConsensusOnAspnet.RaftConsensus.Core.Interfaces;

public interface ILogEntryRef : ILogEntry
{
    public string? SerializeValue();

    public object? GetValue();
}

public interface ILogEntryRef<T> : ILogEntryRef where T : struct
{
    public T? Value { get; }
}
