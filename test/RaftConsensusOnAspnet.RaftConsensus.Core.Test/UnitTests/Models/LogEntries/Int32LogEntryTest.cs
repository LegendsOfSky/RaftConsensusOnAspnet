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

    [Fact]
    private void Create_CreateInt32LogEntry()
    {
        Guid guidIn = Guid.NewGuid();
        Int32LogEntry entry = Int32LogEntry.Create(guidIn , 0 , LogEntryOperation.Put , "test" , 1);
        Assert.NotNull(entry);
        Assert.Equal(guidIn , entry.Guid);
        Assert.Equal(0 , entry.Term);
        Assert.Equal(LogEntryOperation.Put , entry.Operation);
        Assert.Equal("test" , entry.Key);
        Assert.Equal(1 , entry.Value);
    }

    [Fact]
    private void Create_DeleteWithEmptyKey_ThrowArgumentException()
        => Assert.Throws<ArgumentException>(() => Int32LogEntry.Create(Guid.NewGuid() , 0 , LogEntryOperation.Delete , "" , null));

    [Fact]
    private void Create_DeleteWithWhiteSpaceKey_ThrowArgumentException()
        => Assert.Throws<ArgumentException>(() => Int32LogEntry.Create(Guid.NewGuid() , 0 , LogEntryOperation.Delete , "   " , null));

    [Fact]
    private void Create_DeleteWithNullValue_Success()
    {
        Guid guidIn = Guid.NewGuid();
        Int32LogEntry entry = Int32LogEntry.Create(guidIn , 0 , LogEntryOperation.Delete , "test" , null);
        Assert.NotNull(entry);
        Assert.Equal(guidIn , entry.Guid);
        Assert.Equal(0 , entry.Term);
        Assert.Equal(LogEntryOperation.Delete , entry.Operation);
        Assert.Equal("test" , entry.Key);
        Assert.Null(entry.Value);
    }

    [Fact]
    private void Create_DeleteWithNullKey_ThrowArgumentNullException()
        => Assert.Throws<ArgumentNullException>(() => Int32LogEntry.Create(Guid.NewGuid() , 0 , LogEntryOperation.Delete , null , null));

    [Fact]
    private void Create_PutWithEmptyKey_ThrowArgumentException()
        => Assert.Throws<ArgumentException>(() => Int32LogEntry.Create(Guid.NewGuid() , 0 , LogEntryOperation.Put , "" , null));

    [Fact]
    private void Create_PutWithWhiteSpaceKey_ThrowArgumentException()
        => Assert.Throws<ArgumentException>(() => Int32LogEntry.Create(Guid.NewGuid() , 0 , LogEntryOperation.Put , "   " , null));

    [Fact]
    private void Create_PutWithNullKey_ThrowArgumentNullException()
        => Assert.Throws<ArgumentNullException>(() => Int32LogEntry.Create(Guid.NewGuid() , 0 , LogEntryOperation.Put , null , 1));

    [Fact]
    private void Create_PutWithNullValue_ThrowArgumentNullException()
        => Assert.Throws<ArgumentNullException>(() => Int32LogEntry.Create(Guid.NewGuid() , 0 , LogEntryOperation.Put , "test" , null));

    [Theory]
    [InlineData(0D)]
    [InlineData(1F)]
    [InlineData(true)]
    [InlineData("str")]
    private void Create_InvalidValueType_ThrowArgumentException(object value)
        => Assert.Throws<ArgumentException>(() => Int32LogEntry.Create(Guid.NewGuid() , 0 , LogEntryOperation.Put , "test" , value ));

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(1)]
    [InlineData(int.MaxValue)]
    [InlineData(int.MinValue)]
    private void Parse_ValidInput(int value)
    {
        Guid guidIn = Guid.NewGuid();
        Int32LogEntry entry = Int32LogEntry.Parse(guidIn , 0 , LogEntryOperation.Put , "test" , value.ToString());
        Assert.Equal(guidIn , entry.Guid);
        Assert.Equal(0 , entry.Term);
        Assert.Equal(LogEntryOperation.Put , entry.Operation);
        Assert.Equal("test" , entry.Key);
        Assert.Equal(value , entry.Value);
    }

    [Fact]
    private void Parse_NullKey_ThrowArgumentNullException()
        => Assert.Throws<ArgumentNullException>(() => Int32LogEntry.Parse(Guid.NewGuid() , 0 , LogEntryOperation.Put , null , "1"));

    [Fact]
    private void Parse_NullSerializeValue_ThrowArgumentNullException()
        => Assert.Throws<ArgumentNullException>(() => Int32LogEntry.Parse(Guid.NewGuid() , 0 , LogEntryOperation.Put , "test" , null));

    [Fact]
    private void PropertyLogTypeGetter()
        => Assert.NotNull(Int32LogEntry.Create(Guid.NewGuid() , 0 , LogEntryOperation.Put , "test" , 1).LogType);

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(1)]
    [InlineData(int.MaxValue)]
    [InlineData(int.MinValue)]
    private void SerializeValue_HasValue_ReturnValueString(int value)
        => Assert.Equal(value.ToString() , Int32LogEntry.Create(Guid.NewGuid() , 0 , LogEntryOperation.Put , "test" , value ).SerializeValue());

    [Fact]
    private void SerializeValue_NullValue_ReturnNull()
        => Assert.Null(Int32LogEntry.Create(Guid.NewGuid() , 0 , LogEntryOperation.Delete , "test" , null).SerializeValue());
}
