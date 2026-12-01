using Microsoft.Data.Sqlite;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Data;

public interface IDbConnectionCreator
{
    public SqliteConnection CreateAndSetupConnection();
}
