using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests.Models.LogEntries;

public class Int32LogEntryTest
{
    [Fact]
    private void Constructor_CreateLogEntriesWithDeleteOperation_EachLogEntryIsDistintToOthers()
    {
        const int NumberOfCreation = 100;

        Int32LogEntry[] entries = new Int32LogEntry[NumberOfCreation];
        for (int i = 0; i < NumberOfCreation; i++)
            entries[i] = new Int32LogEntry(0 , LogEntryOperation.Delete , "test" , null);
        Assert.Distinct(entries);
    }

    [Fact]
    private void Constructor_CreateLogEntriesWithPutOperation_EachLogEntryIsDistintToOthers()
    {
        const int NumberOfCreation = 100;

        Int32LogEntry[] entries = new Int32LogEntry[NumberOfCreation];
        for (int i = 0; i < NumberOfCreation; i++)
            entries[i] = new Int32LogEntry(0 , LogEntryOperation.Put , "test" , 1);
        Assert.Distinct(entries);
    }

    [Fact]
    private void Constructor_CreateLogEntryWithEmptyKey_ThrowArgumentException()
    {
        Assert.Throws<ArgumentException>(() => new Int32LogEntry(0 , LogEntryOperation.Put    , "" , 0));
        Assert.Throws<ArgumentException>(() => new Int32LogEntry(0 , LogEntryOperation.Delete , "" , null));
        Assert.Throws<ArgumentException>(() => new Int32LogEntry(Guid.NewGuid() , 0 , LogEntryOperation.Put    , "" , 0));
        Assert.Throws<ArgumentException>(() => new Int32LogEntry(Guid.NewGuid() , 0 , LogEntryOperation.Delete , "" , null));
    }

    [Fact]
    private void Constructor_CreateLogEntryWithNegativeTerm_ThrowArgumentOutOfRangeException()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new Int32LogEntry(-1 , LogEntryOperation.Put    , "test" , 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => new Int32LogEntry(-1 , LogEntryOperation.Delete , "test" , null));
        Assert.Throws<ArgumentOutOfRangeException>(() => new Int32LogEntry(Guid.NewGuid() , -1 , LogEntryOperation.Put    , "test" , 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => new Int32LogEntry(Guid.NewGuid() , -1 , LogEntryOperation.Delete , "test" , null));
    }

    [Fact]
    private void Constructor_CreateLogEntryWithNoneOperation_ThrowArgumentOutOfRangeException()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new Int32LogEntry(0 , LogEntryOperation.None , "test" , 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => new Int32LogEntry(Guid.NewGuid() , 0 , LogEntryOperation.None , "test" , 0));
    }

    [Fact]
    private void Constructor_CreateLogEntryWithNullKey_ThrowArgumentNullException()
    {
#pragma warning disable CS8625 // Cannot convert null literal to non-nullable reference type.
        Assert.Throws<ArgumentNullException>(() => new Int32LogEntry(0 , LogEntryOperation.Put    , null , 0));
        Assert.Throws<ArgumentNullException>(() => new Int32LogEntry(0 , LogEntryOperation.Delete , null , null));
        Assert.Throws<ArgumentNullException>(() => new Int32LogEntry(Guid.NewGuid() , 0 , LogEntryOperation.Put    , null , 0));
        Assert.Throws<ArgumentNullException>(() => new Int32LogEntry(Guid.NewGuid() , 0 , LogEntryOperation.Delete , null , null));
#pragma warning restore CS8625 // Cannot convert null literal to non-nullable reference type.
    }

    [Fact]
    private void Constructor_CreateLogEntryWithWhitespaceKey_ThrowArgumentException()
    {
        Assert.Throws<ArgumentException>(() => new Int32LogEntry(0 , LogEntryOperation.Put    , "   " , 0));
        Assert.Throws<ArgumentException>(() => new Int32LogEntry(0 , LogEntryOperation.Delete , "   " , null));
        Assert.Throws<ArgumentException>(() => new Int32LogEntry(Guid.NewGuid() , 0 , LogEntryOperation.Put    , "   " , 0));
        Assert.Throws<ArgumentException>(() => new Int32LogEntry(Guid.NewGuid() , 0 , LogEntryOperation.Delete , "   " , null));
    }
}
