using RaftConsensusOnAspnet.RaftConsensus.Core.Data;
using RaftConsensusOnAspnet.RaftConsensus.Core.Test.Fakes.Data;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests.Data;

[Collection("SqliteInMemory")]
public class RaftNodeMetadataSqliteStorageTest
{
    [Fact]
    private void RaftNodeMetadataSqliteStorageTest_PropertyCurrentTerm_NothingThrowAndDurable()
    {
        RaftNodeMetadataSqliteStorage storage = new RaftNodeMetadataSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        for (int i = 0; i < 10; i++)
        {
            storage.CurrentTerm = i;
            for (int j = 0; j <= i; j++)
                Assert.Equal(i , storage.CurrentTerm);
        }
    }

    [Fact]
    private void RaftNodeMetadataSqliteStorageTest_PropertyVoteInfo_NothingThrowAndDurable()
    {
        RaftNodeMetadataSqliteStorage storage = new RaftNodeMetadataSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        for (int i = 0; i < 10; i++)
        {
            Guid voteFor = Guid.NewGuid();
            storage.VoteInfo = (voteFor, i);
            for (int j = 0; j <= i; j++)
            {
                Assert.Equal(voteFor , storage.VoteInfo.VoteFor);
                Assert.Equal(i , storage.VoteInfo.TermOfVote);
            }
        }
    }

    [Fact]
    private void RaftNodeMetadataSqliteStorageTest_RemoveExistingData_EverythingCleared()
    {
        Guid voteFor = Guid.NewGuid();
        int termOfVote = 4096;
        int currentTerm = 1024;

        RaftNodeMetadataSqliteStorage storage = new RaftNodeMetadataSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid())
        {
            VoteInfo = (voteFor, currentTerm) ,
            CurrentTerm = currentTerm ,
        };
        storage.RemoveExistingData();

        Assert.NotEqual(currentTerm , storage.CurrentTerm);
        Assert.Equal(0 , storage.CurrentTerm);
        Assert.NotEqual(voteFor , storage.VoteInfo.VoteFor);
        Assert.Equal(Guid.Empty , storage.VoteInfo.VoteFor);
        Assert.NotEqual(termOfVote , storage.VoteInfo.TermOfVote);
        Assert.Equal(-1 , storage.VoteInfo.TermOfVote);
    }
}
