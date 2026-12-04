using RaftConsensusOnAspnet.RaftConsensus.Core.Data;
using RaftConsensusOnAspnet.RaftConsensus.Core.Interfaces;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests.Data;

[Collection("SqliteInMemory")]
public class LogEntriesSqliteStorageTest
{
    #region ILogEntriesPersistentStorage
    [Fact]
    private void LogEntriesSqliteStorageTest_IndexGetterAndPropertyCountWithAddRangeAndClear()
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        AnnotationLogEntry[] logEntries =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
        ];

        storage.AddRange(logEntries);
        Assert.Equal(logEntries.Length , storage.Count);
        for (int i = 0; i < logEntries.Length; i++)
        {
            Assert.Equal(logEntries[i].Key       , storage[i].Key);
            Assert.Equal(logEntries[i].Operation , storage[i].Operation);
            Assert.Equal(logEntries[i].Term      , storage[i].Term);
        }

        storage.Clear();
        for (int i = 0; i < logEntries.Length; i++)
            Assert.Throws<ArgumentOutOfRangeException>(() => storage[i]);
    }

    [Fact]
    private void LogEntriesSqliteStorageTest_RemoveExistingData()
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        AnnotationLogEntry[] logEntries =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
        ];

        storage.AddRange(logEntries);
        for (int i = 0; i < logEntries.Length; i++)
        {
            Assert.Equal(logEntries[i].Key       , storage[i].Key);
            Assert.Equal(logEntries[i].Operation , storage[i].Operation);
            Assert.Equal(logEntries[i].Term      , storage[i].Term);
        }

        storage.RemoveExistingData();
        Assert.Empty(storage);
    }

    [Fact]
    private void LogEntriesSqliteStorageTest_RemoveRange()
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        AnnotationLogEntry[] logEntries1 =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
        ];

        storage.AddRange(logEntries1);
        storage.RemoveRange(3 , 2);
        for (int i = 0; i < 3; i++)
        {
            Assert.Equal(logEntries1[i].Key       , storage[i].Key);
            Assert.Equal(logEntries1[i].Operation , storage[i].Operation);
            Assert.Equal(logEntries1[i].Term      , storage[i].Term);
        }
        for (int i = 3; i < logEntries1.Length; i++)
            Assert.Throws<ArgumentOutOfRangeException>(() => storage[i]);

        AnnotationLogEntry[] logEntries2 =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
        ];
        storage.TryOverrideEntriesStartFromAndEraseFutureEntries(logEntries2 , 1);
        Assert.Equal(logEntries1[0].Key       , storage[0].Key);
        Assert.Equal(logEntries1[0].Operation , storage[0].Operation);
        Assert.Equal(logEntries1[0].Term      , storage[0].Term);
        for (int i = 0; i < logEntries1.Length; i++)
        {
            Assert.Equal(logEntries1[i].Key       , storage[i + 1].Key);
            Assert.Equal(logEntries1[i].Operation , storage[i + 1].Operation);
            Assert.Equal(logEntries1[i].Term      , storage[i + 1].Term);
        }

        AnnotationLogEntry[] logEntries3 =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
        ];
        storage.TryOverrideEntriesStartFromAndEraseFutureEntries(logEntries3 , 0);
        for (int i = 0; i < logEntries1.Length; i++)
        {
            Assert.Equal(logEntries1[i].Key       , storage[i].Key);
            Assert.Equal(logEntries1[i].Operation , storage[i].Operation);
            Assert.Equal(logEntries1[i].Term      , storage[i].Term);
        }
    }

    [Theory]
    [InlineData(-1 , 0)]
    [InlineData(0 , -1)]
    [InlineData(5 , 0)]
    [InlineData(0 , 6)]
    private void LogEntriesSqliteStorageTest_RemoveRangeWithInavlidRange_ThrowArgumentOutOfRangeException(int start , int count)
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        AnnotationLogEntry[] logEntries1 =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
        ];
        storage.AddRange(logEntries1);

        Assert.Throws<ArgumentOutOfRangeException>(() => storage.RemoveRange(start , count));
    }

    [Fact]
    private void LogEntriesSqliteStorageTest_TryOverrideEntriesStartFromAndEraseFutureEntries()
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        AnnotationLogEntry[] logEntries1 =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
        ];

        storage.TryOverrideEntriesStartFromAndEraseFutureEntries(logEntries1 , 0);
        for (int i = 0; i < logEntries1.Length; i++)
        {
            Assert.Equal(logEntries1[i].Key       , storage[i].Key);
            Assert.Equal(logEntries1[i].Operation , storage[i].Operation);
            Assert.Equal(logEntries1[i].Term      , storage[i].Term);
        }

        AnnotationLogEntry[] logEntries2 =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
        ];
        storage.TryOverrideEntriesStartFromAndEraseFutureEntries(logEntries2 , 1);
        Assert.Equal(logEntries1[0].Key       , storage[0].Key);
        Assert.Equal(logEntries1[0].Operation , storage[0].Operation);
        Assert.Equal(logEntries1[0].Term      , storage[0].Term);
        for (int i = 0; i < logEntries1.Length; i++)
        {
            Assert.Equal(logEntries1[i].Key       , storage[i + 1].Key);
            Assert.Equal(logEntries1[i].Operation , storage[i + 1].Operation);
            Assert.Equal(logEntries1[i].Term      , storage[i + 1].Term);
        }
    }
    #endregion

    [Fact]
    private void LogEntriesSqliteStorageTest_Add()
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        AnnotationLogEntry entry = new AnnotationLogEntry();
        storage.Add(entry);
        ILogEntry item = Assert.Single(storage);
        Assert.Equal(entry.Key , item.Key);
        Assert.Equal(entry.Operation , storage[0].Operation);
        Assert.Equal(entry.Term , storage[0].Term);
    }

    [Fact]
    private void LogEntriesSqliteStorageTest_Clear()
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        AnnotationLogEntry[] logEntries =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
        ];

        storage.AddRange(logEntries);
        for (int i = 0; i < logEntries.Length; i++)
        {
            Assert.Equal(logEntries[i].Key       , storage[i].Key);
            Assert.Equal(logEntries[i].Operation , storage[i].Operation);
            Assert.Equal(logEntries[i].Term      , storage[i].Term);
        }

        storage.Clear();
        Assert.Empty(storage);
    }

    [Fact]
    private void LogEntriesSqliteStorageTest_Contains()
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        AnnotationLogEntry entry = new AnnotationLogEntry();
        storage.Add(entry);
#pragma warning disable xUnit2017
        Assert.True(storage.Contains(entry));  // testing Contains method, therefore ignore warning
#pragma warning restore xUnit2017
    }

    [Fact]
    private void LogEntriesSqliteStorageTest_ContainsWithTestEntryExist()
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        storage.Add(new AnnotationLogEntry());
#pragma warning disable xUnit2017
        Assert.False(storage.Contains(new AnnotationLogEntry()));  // testing Contains method, therefore ignore warning
#pragma warning restore xUnit2017
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    private void LogEntriesSqliteStorageTest_CopyTo(int index)
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        AnnotationLogEntry[] logEntriesFrom =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
        ];
        AnnotationLogEntry[] logEntriesTo = new AnnotationLogEntry[5 + index];
        storage.AddRange(logEntriesFrom);
        storage.CopyTo(logEntriesTo , index);
        for (int i = 0; i < index; i++)
            Assert.Null(logEntriesTo[i]);
        for (int i = 0; i < logEntriesFrom.Length; i++)
        {
            Assert.Equal(logEntriesTo[index + i].Key       , storage[i].Key);
            Assert.Equal(logEntriesTo[index + i].Operation , storage[i].Operation);
            Assert.Equal(logEntriesTo[index + i].Term      , storage[i].Term);
        }
    }

    [Fact]
    private void LogEntriesSqliteStorageTest_CopyToWithNegativeStartIndex_ThrowArgumentOutOfRangeException()
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        AnnotationLogEntry[] logEntriesFrom =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
        ];
        AnnotationLogEntry[] logEntriesTo = new AnnotationLogEntry[5];
        storage.AddRange(logEntriesFrom);
        Assert.Throws<ArgumentOutOfRangeException>(() => storage.CopyTo(logEntriesTo , -1));
    }

    [Fact]
    private void LogEntriesSqliteStorageTest_CopyToWithStartIndexLargerThanOrEqualToCount_ThrowArgumentOutOfRangeException()
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        AnnotationLogEntry[] logEntriesFrom =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
        ];
        AnnotationLogEntry[] logEntriesTo = new AnnotationLogEntry[5];
        storage.AddRange(logEntriesFrom);
        Assert.Throws<ArgumentOutOfRangeException>(() => storage.CopyTo(logEntriesTo , -1));
    }

    [Fact]
    private void LogEntriesSqliteStorageTest_IndexOf()
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        AnnotationLogEntry[] logEntriesFrom =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
        ];
        storage.AddRange(logEntriesFrom);
        Assert.Throws<ArgumentException>(() => storage.CopyTo(logEntriesFrom , logEntriesFrom.Length));
        Assert.Throws<ArgumentException>(() => storage.CopyTo(logEntriesFrom , logEntriesFrom.Length + 1));
    }

    [Fact]
    private void LogEntriesSqliteStorageTest_IndexOfWithNonExistData_ReturnNegativeOne()
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        AnnotationLogEntry[] logEntriesFrom =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
        ];
        storage.AddRange(logEntriesFrom);
        Assert.Equal(-1 , storage.IndexOf(new AnnotationLogEntry()));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    private void LogEntriesSqliteStorageTest_Insert(int index)
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        AnnotationLogEntry entry = new AnnotationLogEntry();
        AnnotationLogEntry[] logEntriesFrom =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
        ];
        storage.AddRange(logEntriesFrom);
        storage.Insert(index , entry);
        Assert.Equal(index , storage.IndexOf(entry));
    }

    [Theory]
    [InlineData(-1)]
    [InlineData(int.MaxValue)]
    private void LogEntriesSqliteStorageTest_InsertWithInvalidIndex(int index)
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        AnnotationLogEntry entry = new AnnotationLogEntry();
        AnnotationLogEntry[] logEntriesFrom =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
        ];
        storage.AddRange(logEntriesFrom);
        Assert.Throws<ArgumentOutOfRangeException>(() => storage.Insert(index , entry));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    private void LogEntriesSqliteStorageTest_RemoveAtWithExistDate_StorageDoesNotConatinRemovedData(int index)
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        AnnotationLogEntry entry = new AnnotationLogEntry();
        List<AnnotationLogEntry> logEntries =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
        ];
        logEntries.Insert(index , entry);
        storage.AddRange(logEntries);
        Assert.Contains(entry , storage);
        storage.RemoveAt(index);
        Assert.DoesNotContain(entry , storage);
    }

    [Theory]
    [InlineData(-1)]
    [InlineData(5)]
    [InlineData(6)]
    private void LogEntriesSqliteStorageTest_RemoveAtWithInavlidRange_ThrowArgumentOutOfRangeException(int index)
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        AnnotationLogEntry[] logEntries1 =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
        ];
        storage.AddRange(logEntries1);

        Assert.Throws<ArgumentOutOfRangeException>(() => storage.RemoveAt(index));
    }

    [Fact]
    private void LogEntriesSqliteStorageTest_RemoveWithExistDate_Success()
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        AnnotationLogEntry entry = new AnnotationLogEntry();
        AnnotationLogEntry[] logEntries =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            entry ,
        ];
        storage.AddRange(logEntries);
        Assert.Contains(entry , storage);
        Assert.True(storage.Remove(entry));
        Assert.DoesNotContain(entry , storage);
    }

    [Fact]
    private void LogEntriesSqliteStorageTest_RemoveWithNonExistDate_Failed()
    {
        LogEntriesSqliteStorage storage = new LogEntriesSqliteStorage(new InMemorySqliteSqliteConnectionCreator() , Guid.NewGuid());
        AnnotationLogEntry entry = new AnnotationLogEntry();
        AnnotationLogEntry[] logEntries =
        [
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
            new AnnotationLogEntry() ,
        ];
        storage.AddRange(logEntries);
        Assert.DoesNotContain(entry , storage);
        Assert.False(storage.Remove(entry));
        Assert.DoesNotContain(entry , storage);
    }
}
