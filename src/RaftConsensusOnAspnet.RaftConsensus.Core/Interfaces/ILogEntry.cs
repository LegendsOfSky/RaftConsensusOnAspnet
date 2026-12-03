using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Interfaces;

public interface ILogEntry
{
    public Guid Guid { get; }
    public string? Key { get; }
    public string? LogType { get; }
    public LogEntryOperation Operation { get; }
    public int Term { get; }
}
