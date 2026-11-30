using System.Diagnostics.CodeAnalysis;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Dtos.InterNodeMessages;

public record VoteRequestArgs : RequestMessageBase
{
    public int RequesterLastLogIndex
    {
        get;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value , 0);
            field = value;
        }
    }
    public int RequesterLastLogTerm
    {
        get;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value , 0);
            field = value;
        }
    }
}
