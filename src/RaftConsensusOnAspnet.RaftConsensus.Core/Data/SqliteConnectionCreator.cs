using System.Diagnostics.CodeAnalysis;
using Microsoft.Data.Sqlite;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Data;

public class SqliteConnectionCreator : IDbConnectionCreator
{
    private string dbFilePath;


    public SqliteConnectionCreator(string dbFilePathIn)
    {
        dbFilePath = dbFilePathIn;
    }


    [ExcludeFromCodeCoverage]
    public SqliteConnection CreateAndSetupConnection()
    {
        SqliteConnection connection = new SqliteConnection($"Data Source={dbFilePath}");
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
}
