using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Dtos.InterNodeMessages;

public record AppendEntriesArgs : RequestMessageBase
{
    public int PreviousLogIndex
    {
        get;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value , 0);
            field = value;
        }
    }
    public int PreviousLogTerm
    {
        get;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value , 0);
            field = value;
        }
    }
    public int LeaderCommit
    {
        get;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value , 0);
            field = value;
        }
    }
    public required IReadOnlyList<LogEntry> Entries { get; set; }
}
