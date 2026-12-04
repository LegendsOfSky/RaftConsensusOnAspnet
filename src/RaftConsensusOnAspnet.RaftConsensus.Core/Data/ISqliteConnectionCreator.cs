using Microsoft.Data.Sqlite;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Data;

public interface ISqliteConnectionCreator
{
    public SqliteConnection CreateAndSetupConnection();
}
