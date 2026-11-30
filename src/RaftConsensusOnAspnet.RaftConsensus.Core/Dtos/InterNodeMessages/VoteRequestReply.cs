using System.Diagnostics.CodeAnalysis;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Dtos.InterNodeMessages;

[ExcludeFromCodeCoverage]
public record VoteRequestReply : ReplyMessageBase
{
    public bool VoteGranted { get; set; }
}
