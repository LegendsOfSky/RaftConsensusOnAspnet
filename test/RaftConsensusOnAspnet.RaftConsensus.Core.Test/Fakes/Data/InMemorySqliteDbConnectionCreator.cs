using Microsoft.Data.Sqlite;
using RaftConsensusOnAspnet.RaftConsensus.Core.Data;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.Fakes.Data;

public class InMemorySqliteDbConnectionCreator : IDbConnectionCreator
{
    private const string ConnectionString = "Data Source=InMemorySample;Mode=Memory;Cache=Shared";

    private readonly SqliteConnection blockingConnection;

    public InMemorySqliteDbConnectionCreator()
    {
        blockingConnection = new SqliteConnection(ConnectionString);
        blockingConnection.Open();
    }


    public SqliteConnection CreateAndSetupConnection()
    {
        SqliteConnection connection = new SqliteConnection(ConnectionString);
        connection.Open();
        using SqliteCommand pragma = connection.CreateCommand();
        pragma.CommandText = """
            PRAGMA foreign_keys = ON;
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = FULL;
            PRAGMA busy_timeout = 50;
            """;
        pragma.ExecuteNonQuery();
        return connection;
    }


    ~InMemorySqliteDbConnectionCreator()
    {
        blockingConnection.Close();
    }
}
