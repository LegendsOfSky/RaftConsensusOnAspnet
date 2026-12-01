using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests.Models.LogEntries;

public class LogEntryTest
{
    [Fact]
    private void Constructor_CreateLogEntries_EachLogEntryIsDistintToOthers()
    {
        const int NumberOfCreation = 100;

        LogEntry[] entries = new LogEntry[NumberOfCreation];
        for (int i = 0; i < NumberOfCreation; i++)
            entries[i] = new LogEntry();
        Assert.Distinct(entries);
    }

    [Fact]
    private void Constructor_CreateLogEntriesWithDeleteOperation_EachLogEntryIsDistintToOthers()
    {
        const int NumberOfCreation = 100;

        LogEntry[] entries;

        entries = new LogEntry[NumberOfCreation];
        for (int i = 0; i < NumberOfCreation; i++)
            entries[i] = new LogEntry(0 , LogEntryOperation.Delete , "test");
        Assert.Distinct(entries);

        entries = new LogEntry[NumberOfCreation];
        for (int i = 0; i < NumberOfCreation; i++)
            entries[i] = new LogEntry(Guid.NewGuid() , 0 , LogEntryOperation.Delete , "test");
        Assert.Distinct(entries);
    }

    [Fact]
    private void Constructor_CreateLogEntriesWithNoneOperation_EachLogEntryIsDistintToOthers()
    {
        const int NumberOfCreation = 100;

        LogEntry[] entries;

        entries = new LogEntry[NumberOfCreation];
        for (int i = 0; i < NumberOfCreation; i++)
            entries[i] = new LogEntry();
        Assert.Distinct(entries);

        entries = new LogEntry[NumberOfCreation];
        for (int i = 0; i < NumberOfCreation; i++)
            entries[i] = new LogEntry(0 , LogEntryOperation.None , "test");
        Assert.Distinct(entries);

        entries = new LogEntry[NumberOfCreation];
        for (int i = 0; i < NumberOfCreation; i++)
            entries[i] = new LogEntry(Guid.NewGuid() , 0 , LogEntryOperation.None , "test");
        Assert.Distinct(entries);
    }

    [Fact]
    private void Constructor_CreateLogEntryWithEmptyspaceKeyOnDelete_ThrowsArgumentException()
        => Assert.Throws<ArgumentException>(() => new LogEntry(0 , LogEntryOperation.Delete , ""));

    [Fact]
    private void Constructor_CreateLogEntryWithNegativeTerm_ThrowsArgumentOutOfRangeException()
        => Assert.Throws<ArgumentOutOfRangeException>(() => new LogEntry(-1 , LogEntryOperation.None , null));

    [Fact]
    private void Constructor_CreateLogEntryWithNullKeyOnDelete_ThrowsArgumentNullException()
        => Assert.Throws<ArgumentNullException>(() => new LogEntry(0 , LogEntryOperation.Delete , null));

    [Fact]
    private void Constructor_CreateLogEntryWithPutOperation_ThrowInvalidOperationException()
    {
        Assert.Throws<InvalidOperationException>(() => new LogEntry(0 , LogEntryOperation.Put , "test"));
        Assert.Throws<InvalidOperationException>(() => new LogEntry(Guid.NewGuid() , 0 , LogEntryOperation.Put , "test"));
    }

    [Fact]
    private void Constructor_CreateLogEntryWithWhitespaceKeyOnDelete_ThrowsArgumentException()
        => Assert.Throws<ArgumentException>(() => new LogEntry(0 , LogEntryOperation.Delete , "  "));
}
