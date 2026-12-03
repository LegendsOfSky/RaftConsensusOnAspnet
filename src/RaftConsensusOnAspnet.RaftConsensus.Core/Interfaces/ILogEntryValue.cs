namespace RaftConsensusOnAspnet.RaftConsensus.Core.Interfaces;

public interface ILogEntryValue : ILogEntry
{
    public string? SerializeValue();

    public object? GetValue();
}

public interface ILogEntryValue<T> : ILogEntryValue where T : struct
{
    public T? Value { get; }
}
