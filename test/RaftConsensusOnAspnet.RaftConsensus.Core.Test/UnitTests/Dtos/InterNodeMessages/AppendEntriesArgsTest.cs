using RaftConsensusOnAspnet.RaftConsensus.Core.Dtos.InterNodeMessages;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests.Dtos.InterNodeMessages;

public class AppendEntriesArgsTest
{
    [Fact]
    private void AppendEntriesArgs_PropertyPreviousLogIndexSetToValidRange_Success()
    {
        const int Margin = 10;

        AppendEntriesArgs args = new AppendEntriesArgs
        {
            ReceiverId = Guid.NewGuid() ,
            RequesterId = Guid.NewGuid() ,
            RequesterTerm = int.MaxValue ,

            Entries = [] ,
            LeaderCommit = int.MaxValue ,
            PreviousLogIndex =  int.MaxValue ,
            PreviousLogTerm =  int.MaxValue ,
        };
        for (int i = 0; i < Margin; i++)
            args.PreviousLogIndex = i;
        for (int i = 0; i < Margin; i++)
            args.PreviousLogIndex = int.MaxValue - i;
    }

    [Fact]
    private void AppendEntriesArgs_PropertyPreviousLogIndexSetToLessThanZero_ThrowArgumentOutOfRangeException()
    {
        const int Margin = 10;

        AppendEntriesArgs args = new AppendEntriesArgs
        {
            ReceiverId = Guid.NewGuid() ,
            RequesterId = Guid.NewGuid() ,
            RequesterTerm = int.MaxValue ,

            Entries = [] ,
            LeaderCommit = int.MaxValue ,
            PreviousLogIndex =  int.MaxValue ,
            PreviousLogTerm =  int.MaxValue ,
        };
        for (int i = 0; i < Margin; i++)
            Assert.Throws<ArgumentOutOfRangeException>(() => args.PreviousLogIndex = -Margin);
        for (int i = 0; i < Margin; i++)
            Assert.Throws<ArgumentOutOfRangeException>(() => args.PreviousLogIndex = int.MinValue + i);
    }

    [Fact]
    private void AppendEntriesArgs_PropertyPreviousLogTermSetToValidRange_Success()
    {
        const int Margin = 10;

        AppendEntriesArgs args = new AppendEntriesArgs
        {
            ReceiverId = Guid.NewGuid() ,
            RequesterId = Guid.NewGuid() ,
            RequesterTerm = int.MaxValue ,

            Entries = [] ,
            LeaderCommit = int.MaxValue ,
            PreviousLogIndex =  int.MaxValue ,
            PreviousLogTerm =  int.MaxValue ,
        };
        for (int i = 0; i < Margin; i++)
            args.PreviousLogTerm = i;
        for (int i = 0; i < Margin; i++)
            args.PreviousLogTerm = int.MaxValue - i;
    }

    [Fact]
    private void AppendEntriesArgs_PropertyPreviousLogTermSetToLessThanZero_ThrowArgumentOutOfRangeException()
    {
        const int Margin = 10;

        AppendEntriesArgs args = new AppendEntriesArgs
        {
            ReceiverId = Guid.NewGuid() ,
            RequesterId = Guid.NewGuid() ,
            RequesterTerm = int.MaxValue ,

            Entries = [] ,
            LeaderCommit = int.MaxValue ,
            PreviousLogIndex =  int.MaxValue ,
            PreviousLogTerm =  int.MaxValue ,
        };
        for (int i = 0; i < Margin; i++)
            Assert.Throws<ArgumentOutOfRangeException>(() => args.PreviousLogTerm = -Margin);
        for (int i = 0; i < Margin; i++)
            Assert.Throws<ArgumentOutOfRangeException>(() => args.PreviousLogTerm = int.MinValue + i);
    }

    [Fact]
    private void AppendEntriesArgs_PropertyLeaderCommitSetToValidRange_Success()
    {
        const int Margin = 10;

        AppendEntriesArgs args = new AppendEntriesArgs
        {
            ReceiverId = Guid.NewGuid() ,
            RequesterId = Guid.NewGuid() ,
            RequesterTerm = int.MaxValue ,

            Entries = [] ,
            LeaderCommit = int.MaxValue ,
            PreviousLogIndex =  int.MaxValue ,
            PreviousLogTerm =  int.MaxValue ,
        };
        for (int i = 0; i < Margin; i++)
            args.LeaderCommit = i;
        for (int i = 0; i < Margin; i++)
            args.LeaderCommit = int.MaxValue - i;
    }

    [Fact]
    private void AppendEntriesArgs_PropertyLeaderCommitSetToLessThanZero_ThrowArgumentOutOfRangeException()
    {
        const int Margin = 10;

        AppendEntriesArgs args = new AppendEntriesArgs
        {
            ReceiverId = Guid.NewGuid() ,
            RequesterId = Guid.NewGuid() ,
            RequesterTerm = int.MaxValue ,

            Entries = [] ,
            LeaderCommit = int.MaxValue ,
            PreviousLogIndex =  int.MaxValue ,
            PreviousLogTerm =  int.MaxValue ,
        };
        for (int i = 0; i < Margin; i++)
            Assert.Throws<ArgumentOutOfRangeException>(() => args.LeaderCommit = -Margin);
        for (int i = 0; i < Margin; i++)
            Assert.Throws<ArgumentOutOfRangeException>(() => args.LeaderCommit = int.MinValue + i);
    }
}
