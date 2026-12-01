using System.Reflection;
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

    [Fact]
    private void GetLogType_DistintLogTypeForEachObjectType()
    {
        List<string> logTypes = [];
        IEnumerable<Type> subTypes = Assembly.GetExecutingAssembly().GetTypes().Where(t => t.IsSubclassOf(typeof(LogEntry)) && !t.IsAbstract);
        foreach (Type type in subTypes)
        {
            MethodInfo? method = type.GetMethod("GetLogType" , BindingFlags.Public | BindingFlags.Static);
            Assert.NotNull(method);
            object? objResult = method.Invoke(null, null);
            Assert.NotNull(objResult);
            string logType = Assert.IsType<string>(objResult);
            logTypes.Add(logType);
        }
        Assert.Distinct(logTypes);
    }

    [Fact]
    private void GetValue_ThrowNotSuportedException()
        => Assert.Throws<NotSupportedException>(() => new LogEntry().GetValue());

    [Fact]
    private void MemberWiseEqualityCheck_WithDifferentGuid_True()
        => Assert.True(
            new LogEntry(Guid.NewGuid() , 0 , LogEntryOperation.None , null)
               .MemberWiseEqualityCheck(new LogEntry(Guid.NewGuid() , 0 , LogEntryOperation.None , null)));

    [Fact]
    private void MemberWiseEqualityCheck_WithDifferentKey_False()
        => Assert.False(
            new LogEntry(Guid.NewGuid() , 0 , LogEntryOperation.Delete , "A")
               .MemberWiseEqualityCheck(new LogEntry(Guid.NewGuid() , 0 , LogEntryOperation.Delete , "B")));

    [Fact]
    private void MemberWiseEqualityCheck_WithDifferentOperation_False()
        => Assert.False(
            new LogEntry(Guid.NewGuid() , 0 , LogEntryOperation.None , null)
               .MemberWiseEqualityCheck(new LogEntry(Guid.NewGuid() , 0 , LogEntryOperation.Delete , "A")));

    [Fact]
    private void MemberWiseEqualityCheck_WithDifferentTerm_False()
        => Assert.False(
            new LogEntry(Guid.NewGuid() , 0 , LogEntryOperation.None , null)
               .MemberWiseEqualityCheck(new LogEntry(Guid.NewGuid() , 1 , LogEntryOperation.None , null)));

    [Fact]
    private void MemberWiseEqualityCheck_WithDistintGuid_True() => Assert.True(new LogEntry().MemberWiseEqualityCheck(new LogEntry()));

    [Theory]
    [InlineData(0)]
    [InlineData(0D)]
    [InlineData(true)]
    [InlineData("str")]
    private void MemberWiseEqualityCheck_WithNonLogEntry_False(object obj) => Assert.False(new LogEntry().MemberWiseEqualityCheck(obj));

    [Fact]
    private void MemberWiseEqualityCheck_WithNullObject_False() => Assert.False(new LogEntry().MemberWiseEqualityCheck(null));

    [Fact]
    private void SerializeValue_ReturnNull() => Assert.Null(new LogEntry().SerializeValue());
}
