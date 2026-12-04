using System.Collections;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using Microsoft.Data.Sqlite;
using RaftConsensusOnAspnet.RaftConsensus.Core.Interfaces;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;
using RaftConsensusOnAspnet.RaftConsensus.Core.Services;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Data;

public class LogEntriesSqliteStorage : ILogEntriesPersistentStorage
{
    public ILogEntry this[int index]
    {
        get => CachedLogEntries[index];
        set => throw new NotSupportedException();
    }
    public bool IsReadOnly => false;
    public int Count => CachedLogEntries.Count;
    [NotNull] private IReadOnlyList<ILogEntry>? CachedLogEntries
    {
        get => field ??= ReadFromDatabase();
        set => field = value is null ? null : field;
    }

    private readonly ISqliteConnectionCreator sqliteConnectionCreator;
    private readonly TraceSource debugTrace;
    private readonly TraceSource standardTrace;


    public LogEntriesSqliteStorage(ISqliteConnectionCreator sqliteConnectionCreatorIn , Guid nodeId ,
                                   IEnumerable<TraceListener>? standardTraceListenersIn = null , IEnumerable<TraceListener>? debugTraceListenersIn = null)
    {
        sqliteConnectionCreator = sqliteConnectionCreatorIn;
        using SqliteConnection connection = sqliteConnectionCreator.CreateAndSetupConnection();
        CreateTableForLogEntries(connection);

        /* Setup logging */
        standardTrace = new TraceSource($"{"LogEntry",-12}.{nodeId}" , SourceLevels.All);  // <--+-< standard trace
        standardTrace.Listeners.Clear();                                                   //    |
        foreach (TraceListener listener in standardTraceListenersIn ?? [])                 //    |
            standardTrace.Listeners.Add(listener);  // <-----------------------------------------+
        debugTrace = new TraceSource($"{"LogEntry",-12}.{nodeId}" , SourceLevels.All);  // <--+-< debug trace
        debugTrace.Listeners.Clear();                                                   //    |
        foreach (TraceListener listener in debugTraceListenersIn ?? [])                 //    |
            debugTrace.Listeners.Add(listener);  // <-----------------------------------------+
    }


    #region Interface implementations
    public void Add(ILogEntry entry) => AddRange([entry]);

    public void AddRange(IReadOnlyList<ILogEntry> newEntries) => TryOverrideEntriesStartFromAndEraseFutureEntries(newEntries , Count);

    public void Clear() => WriteToDatabase([]);

    public bool Contains(ILogEntry item) => CachedLogEntries.Contains(item);

    public void CopyTo(ILogEntry[] array , int arrayIndex) => new List<ILogEntry>(CachedLogEntries).CopyTo(array , arrayIndex);

    public IEnumerator<ILogEntry> GetEnumerator() => CachedLogEntries.GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    public int IndexOf(ILogEntry item) => new List<ILogEntry>(CachedLogEntries).IndexOf(item);

    public void Insert(int index , ILogEntry entry)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(index , Count);
        ArgumentOutOfRangeException.ThrowIfLessThan(index , 0);

        using SqliteConnection connection = sqliteConnectionCreator.CreateAndSetupConnection();
        using SqliteTransaction transaction = connection.BeginTransaction();
        try
        {
#pragma warning disable S2077
            using SqliteCommand moveToNegativeSpace = new SqliteCommand(
                    $"""
                    UPDATE LogEntries
                    SET Id = -(Id + 1)
                    WHERE Id >= {index}
                    """ , connection , transaction  // "ORDER BY" increments larger ID first to prevent ID collision (enforce unique constraint).
                );
            moveToNegativeSpace.ExecuteNonQuery();

            using SqliteCommand moveBackAndCreateSpace = new SqliteCommand(
                    """
                    UPDATE LogEntries
                    SET Id = -Id
                    WHERE Id < 0;
                    """ , connection , transaction  // "ORDER BY" increments larger ID first to prevent ID collision (enforce unique constraint).
                );
            moveBackAndCreateSpace.ExecuteNonQuery();

            using SqliteCommand addEntry = new SqliteCommand(
                    $"""
                    INSERT INTO LogEntries (Id , Guid , Term , Operation , LogType , Key , Value)
                    VALUES (
                            {index} , $guid , $term , $operation , $logType , $key , $value
                        );
                    """ , connection , transaction
                    );
            string? serializedValue = entry switch
            {
                ILogEntryRef refEntry     => refEntry.SerializeValue() ,
                ILogEntryValue valueEntry => valueEntry.SerializeValue() ,
                _                         => null ,
            };
            addEntry.Parameters.AddWithValue("$guid"      , entry.Guid.ToString());
            addEntry.Parameters.AddWithValue("$term"      , entry.Term           );
            addEntry.Parameters.AddWithValue("$operation" , (int)entry.Operation );
            addEntry.Parameters.AddWithValue("$logType"   , entry.LogType        );
            addEntry.Parameters.AddWithValue("$key"       , entry.Key       ?? (object)DBNull.Value);
            addEntry.Parameters.AddWithValue("$value"     , serializedValue ?? (object)DBNull.Value);
            addEntry.ExecuteNonQuery();
#pragma warning restore S2077

            transaction.Commit();
        }
        catch (Exception e)
        {
            standardTrace.TraceEvent(TraceEventType.Error , 0 , $"Cannot insert new log entry to database. Error: \n{e}");
            transaction.Rollback();
            throw;
        }
        CachedLogEntries = null;
    }

    /// <remarks>
    ///     <b>REMARKS:</b>
    ///     <list type="bullet">
    ///         <item> Removes all entries after startIndex. </item>
    ///         <item> Invalidates <see cref="CachedLogEntries"/>. </item>
    ///     </list>
    /// </remarks>
    public bool TryOverrideEntriesStartFromAndEraseFutureEntries(IReadOnlyList<ILogEntry> entriesToAppend , int startIndex)
    {
        if (Count < startIndex)
        {
            standardTrace.TraceEvent(TraceEventType.Warning , 0 , "Append entries failed because of missing logs");
            return false;
        }

        using SqliteConnection connection = sqliteConnectionCreator.CreateAndSetupConnection();
        using SqliteTransaction transaction = connection.BeginTransaction();
        try
        {
            RemoveEntriesInRangeViaTransactionConnection(startIndex , Count - startIndex  , transaction , connection);

            using SqliteCommand addEntry = new SqliteCommand(
                    """
                    INSERT INTO LogEntries (Id , Guid , Term , Operation , LogType , Key , Value)
                    VALUES (
                            $id , $guid , $term , $operation , $logType , $key , $value
                        );
                    """ , connection , transaction
                );
            SqliteParameter varId        = addEntry.Parameters.Add("$id"        , SqliteType.Integer);
            SqliteParameter varGuid      = addEntry.Parameters.Add("$guid"      , SqliteType.Text   );
            SqliteParameter varTerm      = addEntry.Parameters.Add("$term"      , SqliteType.Integer);
            SqliteParameter varOperation = addEntry.Parameters.Add("$operation" , SqliteType.Integer);
            SqliteParameter varLogType   = addEntry.Parameters.Add("$logType"   , SqliteType.Text   );
            SqliteParameter varKey       = addEntry.Parameters.Add("$key"       , SqliteType.Text   );
            SqliteParameter varValue     = addEntry.Parameters.Add("$value"     , SqliteType.Text   );
            int index = startIndex;
            foreach (ILogEntry entry in entriesToAppend)
            {
                string? serializedValue = entry switch
                {
                   ILogEntryRef refEntry     => refEntry.SerializeValue() ,
                   ILogEntryValue valueEntry => valueEntry.SerializeValue() ,
                   _                         => null ,
                };

                varId       .Value = index++;
                varGuid     .Value = entry.Guid.ToString();
                varTerm     .Value = entry.Term;
                varOperation.Value = (int)entry.Operation;
                varLogType  .Value = entry.LogType;
                varKey      .Value = entry.Key       ?? (object)DBNull.Value;
                varValue    .Value = serializedValue ?? (object)DBNull.Value;
                addEntry.ExecuteNonQuery();
            }

            transaction.Commit();
        }
        catch (Exception e)
        {
            standardTrace.TraceEvent(TraceEventType.Error , 0 , $"Cannot insert new log entry (start at {startIndex}) to database. Error: \n{e}");
            transaction.Rollback();
            return false;
        }
        CachedLogEntries = null;
        return true;
    }

    public bool Remove(ILogEntry item)
    {
        int index = new List<ILogEntry>(CachedLogEntries).IndexOf(item);
        if (index == -1)
            return false;
        RemoveAt(index);
        return true;
    }

    public void RemoveAt(int index)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(index , 0);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(index , Count);

        using SqliteConnection connection = sqliteConnectionCreator.CreateAndSetupConnection();
        using SqliteTransaction transaction = connection.BeginTransaction();
        try
        {
            RemoveEntriesInRangeViaTransactionConnection(index , 1  , transaction , connection);
            transaction.Commit();
        }
        catch (Exception e)
        {
            standardTrace.TraceEvent(TraceEventType.Error , 0 , $"Cannot remove log entries at {index}. Error: \n{e}");
            transaction.Rollback();
            throw;
        }
        CachedLogEntries = null;
    }

    public void RemoveExistingData()
    {
        const string TraceMessage = "Remove existing log entries.";
        standardTrace.TraceEvent(TraceEventType.Information , 0 , TraceMessage);
        debugTrace.TraceEvent(TraceEventType.Information , 0 , TraceMessage);

        Clear();
    }

    /// <remarks> <b>REMARKS:</b> Invalidates <see cref="CachedLogEntries"/>. </remarks>
    public void RemoveRange(int start , int count)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(start , 0);
        ArgumentOutOfRangeException.ThrowIfLessThan(count , 0);
        ArgumentOutOfRangeException.ThrowIfEqual(start , Count);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(start + count , Count);

        using SqliteConnection connection = sqliteConnectionCreator.CreateAndSetupConnection();
        using SqliteTransaction transaction = connection.BeginTransaction();
        try
        {
            RemoveEntriesInRangeViaTransactionConnection(start , count  , transaction , connection);
            transaction.Commit();
        }
        catch (Exception e)
        {
            standardTrace.TraceEvent(TraceEventType.Error , 0 , $"Cannot remove log entries from {start} to {start + count}(Exclusive). Error: \n{e}");
            transaction.Rollback();
            throw;
        }
        CachedLogEntries = null;
    }
    #endregion

    private static void CreateTableForLogEntries(SqliteConnection connection)
    {
        using SqliteCommand createLogEntriesTable = new SqliteCommand(
                """
                CREATE TABLE IF NOT EXISTS LogEntries (
                    Id        INTEGER NOT NULL UNIQUE ,
                    Guid      TEXT    NOT NULL UNIQUE ,
                    Term      INTEGER NOT NULL ,
                    Operation INTEGER NOT NULL ,
                    LogType   TEXT    NOT NULL ,
                    Key       TEXT ,
                    Value     TEXT
                );
                """ , connection
            );
        createLogEntriesTable.ExecuteNonQuery();
    }

    /// <summary> Removes "<paramref name="count"/>" amount of entries starting from "<paramref name="startIndex"/>" without leaving a gap. </summary>
    private static void RemoveEntriesInRangeViaTransactionConnection(int startIndex , int count , SqliteTransaction transaction , SqliteConnection connection)
    {
#pragma warning disable S2077
        using SqliteCommand removeEntries = new SqliteCommand(
                $"""
                DELETE FROM LogEntries
                WHERE Id >= {startIndex} AND Id < {startIndex + count};
                """ , connection , transaction
            );
        removeEntries.ExecuteNonQuery();

        using SqliteCommand removeGap = new SqliteCommand(
                $"""
                UPDATE LogEntries
                SET Id = Id - {count}
                WHERE Id >= {startIndex};
                """ , connection , transaction
            );
        removeGap.ExecuteNonQuery();
#pragma warning restore S2077
    }

    private List<ILogEntry> ReadFromDatabase()
    {
        using SqliteConnection connection = sqliteConnectionCreator.CreateAndSetupConnection();
        return ReadFromDatabaseUsingConnection(connection);
    }

    private List<ILogEntry> ReadFromDatabaseUsingConnection(SqliteConnection connection , SqliteTransaction? transaction = null)
    {
        List<ILogEntry> entries = [];
        using SqliteCommand readLogEntries = connection.CreateCommand();
        readLogEntries.CommandText = "SELECT Id , Guid , Term , Operation , LogType , Key , Value FROM LogEntries ORDER BY Id;";
        if (transaction is not null)
            readLogEntries.Transaction = transaction;
        using SqliteDataReader reader = readLogEntries.ExecuteReader();
        while (reader.Read())
        {
            Guid              guid            = reader.GetGuid(1);
            int               term            = reader.GetInt32(2);
            LogEntryOperation operation       = reader.GetFieldValue<LogEntryOperation>(3);
            string            logType         = reader.GetString(4);
            string?           key             = reader.IsDBNull(5) ? null : reader.GetFieldValue<string?>(5);
            string?           serializedValue = reader.IsDBNull(6) ? null : reader.GetString(6);
            entries.Add(LogEntryManager.Parse(logType , guid , term , operation , key , serializedValue));
        }
        CachedLogEntries = entries;
        return entries;
    }

    /// <summary> Overwrites the entire database by new entries. </summary>
    private void WriteToDatabase(IReadOnlyList<ILogEntry> entriesToSerialize) => TryOverrideEntriesStartFromAndEraseFutureEntries(entriesToSerialize , 0);
}
