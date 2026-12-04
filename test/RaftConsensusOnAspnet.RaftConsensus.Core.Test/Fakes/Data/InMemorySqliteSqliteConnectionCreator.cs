using System.Data;
using Microsoft.Data.Sqlite;
using RaftConsensusOnAspnet.RaftConsensus.Core.Data;


public class InMemorySqliteSqliteConnectionCreator : ISqliteConnectionCreator, IDisposable
{
    private readonly string connectionString;
    private readonly SqliteConnection blockingConnection;
    private bool disposed;


    public InMemorySqliteSqliteConnectionCreator()
    {
        // Unique name → completely isolated in-memory database
        connectionString = $"Data Source=InMemory_{Guid.NewGuid():N};Mode=Memory;Cache=Shared;Pooling=false";

        blockingConnection = new SqliteConnection(connectionString);
        blockingConnection.Open();
    }


    public SqliteConnection CreateAndSetupConnection()
    {
        var connection = new SqliteConnection(connectionString);
        connection.Open();

        using var pragma = connection.CreateCommand();
        pragma.CommandText = """
            PRAGMA foreign_keys = ON;
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = FULL;
            PRAGMA busy_timeout = 50;
            """;
        pragma.ExecuteNonQuery();

        return connection;
    }

    public void Dispose()
    {
        if (disposed) return;
        disposed = true;

        if (blockingConnection.State != ConnectionState.Closed)
            blockingConnection.Close();

        blockingConnection.Dispose();
        SqliteConnection.ClearAllPools();
    }
}
