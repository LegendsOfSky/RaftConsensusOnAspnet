using RaftConsensusOnAspnet.RaftConsensus.Core.Dtos.InterNodeMessages;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests.Dtos.InterNodeMessages;

public class VoteRequestArgsTest
{
    [Fact]
    private void VoteRequestArgs_PropertyRequesterLastLogIndexSetToValidRange_Success()
    {
        const int Margin = 10;

        VoteRequestArgs args = new VoteRequestArgs
        {
            ReceiverId = Guid.NewGuid() ,
            RequesterId = Guid.NewGuid() ,
            RequesterTerm = int.MaxValue ,

            RequesterLastLogTerm = int.MaxValue ,
            RequesterLastLogIndex =  int.MaxValue ,
        };
        for (int i = 0; i < Margin; i++)
            args.RequesterLastLogIndex = i;
        for (int i = 0; i < Margin; i++)
            args.RequesterLastLogIndex = int.MaxValue - i;
    }

    [Fact]
    private void VoteRequestArgs_PropertyRequesterLastLogIndexSetToLessThanZero_ThrowArgumentOutOfRangeException()
    {
        const int Margin = 10;

        VoteRequestArgs args = new VoteRequestArgs
        {
            ReceiverId = Guid.NewGuid() ,
            RequesterId = Guid.NewGuid() ,
            RequesterTerm = int.MaxValue ,

            RequesterLastLogTerm = int.MaxValue ,
            RequesterLastLogIndex =  int.MaxValue ,
        };
        for (int i = 0; i < Margin; i++)
            Assert.Throws<ArgumentOutOfRangeException>(() => args.RequesterLastLogIndex = -Margin);
        for (int i = 0; i < Margin; i++)
            Assert.Throws<ArgumentOutOfRangeException>(() => args.RequesterLastLogIndex = int.MinValue + i);
    }

    [Fact]
    private void VoteRequestArgs_PropertyRequesterLastLogTermSetToValidRange_Success()
    {
        const int Margin = 10;

        VoteRequestArgs args = new VoteRequestArgs
        {
            ReceiverId = Guid.NewGuid() ,
            RequesterId = Guid.NewGuid() ,
            RequesterTerm = int.MaxValue ,

            RequesterLastLogTerm = int.MaxValue ,
            RequesterLastLogIndex =  int.MaxValue ,
        };
        for (int i = 0; i < Margin; i++)
            args.RequesterLastLogTerm = i;
        for (int i = 0; i < Margin; i++)
            args.RequesterLastLogTerm = int.MaxValue - i;
    }

    [Fact]
    private void VoteRequestArgs_PropertyRequesterLastLogTermSetToLessThanZero_ThrowArgumentOutOfRangeException()
    {
        const int Margin = 10;

        VoteRequestArgs args = new VoteRequestArgs
        {
            ReceiverId = Guid.NewGuid() ,
            RequesterId = Guid.NewGuid() ,
            RequesterTerm = int.MaxValue ,

            RequesterLastLogTerm = int.MaxValue ,
            RequesterLastLogIndex =  int.MaxValue ,
        };
        for (int i = 0; i < Margin; i++)
            Assert.Throws<ArgumentOutOfRangeException>(() => args.RequesterLastLogTerm = -Margin);
        for (int i = 0; i < Margin; i++)
            Assert.Throws<ArgumentOutOfRangeException>(() => args.RequesterLastLogTerm = int.MinValue + i);
    }
}
