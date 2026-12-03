using System.Reflection;
using RaftConsensusOnAspnet.RaftConsensus.Core.Interfaces;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests.Models.LogEntries;

public class AnnotationLogEntryTest
{
    [Fact]
    private void Constructor_CreateLogEntries_EachLogEntryIsDistinctToOthers()
    {
        const int NumberOfCreation = 100;

        ILogEntry[] entries = new ILogEntry[NumberOfCreation];
        for (int i = 0; i < NumberOfCreation; i++)
            entries[i] = new AnnotationLogEntry();
        Assert.Distinct(entries);
    }

    [Fact]
    private void Constructor_CreateLogEntriesWithDeleteOperation_EachLogEntryIsDistinctToOthers()
    {
        const int NumberOfCreation = 100;

        ILogEntry[] entries;

        entries = new ILogEntry[NumberOfCreation];
        for (int i = 0; i < NumberOfCreation; i++)
            entries[i] = new AnnotationLogEntry(0 , LogEntryOperation.Delete , "test");
        Assert.Distinct(entries);

        entries = new ILogEntry[NumberOfCreation];
        for (int i = 0; i < NumberOfCreation; i++)
            entries[i] = new AnnotationLogEntry(Guid.NewGuid() , 0 , LogEntryOperation.Delete , "test");
        Assert.Distinct(entries);
    }

    [Fact]
    private void Constructor_CreateLogEntriesWithNoneOperation_EachLogEntryIsDistinctToOthers()
    {
        const int NumberOfCreation = 100;

        ILogEntry[] entries;

        entries = new ILogEntry[NumberOfCreation];
        for (int i = 0; i < NumberOfCreation; i++)
            entries[i] = new AnnotationLogEntry();
        Assert.Distinct(entries);

        entries = new ILogEntry[NumberOfCreation];
        for (int i = 0; i < NumberOfCreation; i++)
            entries[i] = new AnnotationLogEntry(0 , LogEntryOperation.None , "test");
        Assert.Distinct(entries);

        entries = new ILogEntry[NumberOfCreation];
        for (int i = 0; i < NumberOfCreation; i++)
            entries[i] = new AnnotationLogEntry(Guid.NewGuid() , 0 , LogEntryOperation.None , "test");
        Assert.Distinct(entries);
    }

    [Fact]
    private void Constructor_CreateLogEntryWithEmptySpaceKeyOnDelete_ThrowsArgumentException()
        => Assert.Throws<ArgumentException>(() => new AnnotationLogEntry(0 , LogEntryOperation.Delete , ""));

    [Fact]
    private void Constructor_CreateLogEntryWithNegativeTerm_ThrowsArgumentOutOfRangeException()
        => Assert.Throws<ArgumentOutOfRangeException>(() => new AnnotationLogEntry(-1 , LogEntryOperation.None , null));

    [Fact]
    private void Constructor_CreateLogEntryWithNullKeyOnDelete_ThrowsArgumentNullException()
        => Assert.Throws<ArgumentNullException>(() => new AnnotationLogEntry(0 , LogEntryOperation.Delete , null));

    [Fact]
    private void Constructor_CreateLogEntryWithPutOperation_ThrowInvalidOperationException()
    {
        Assert.Throws<InvalidOperationException>(() => new AnnotationLogEntry(0 , LogEntryOperation.Put , "test"));
        Assert.Throws<InvalidOperationException>(() => new AnnotationLogEntry(Guid.NewGuid() , 0 , LogEntryOperation.Put , "test"));
    }

    [Fact]
    private void Constructor_CreateLogEntryWithWhitespaceKeyOnDelete_ThrowsArgumentException()
        => Assert.Throws<ArgumentException>(() => new AnnotationLogEntry(0 , LogEntryOperation.Delete , "  "));

    [Fact]
    private void Create_CreateLogEntriesWithDeleteOperation_EachLogEntryIsDistinctToOthers()
    {
        const int NumberOfCreation = 100;

        ILogEntry[] entries = new ILogEntry[NumberOfCreation];
        for (int i = 0; i < NumberOfCreation; i++)
            entries[i] = AnnotationLogEntry.Create(Guid.NewGuid() , 0 , LogEntryOperation.Delete , "test" , null);
        Assert.Distinct(entries);
    }

    [Fact]
    private void Create_CreateLogEntriesWithNoneOperation_EachLogEntryIsDistinctToOthers()
    {
        const int NumberOfCreation = 100;

        ILogEntry[] entries = new ILogEntry[NumberOfCreation];
        for (int i = 0; i < NumberOfCreation; i++)
            entries[i] = AnnotationLogEntry.Create(Guid.NewGuid() , 0 , LogEntryOperation.None , null , null);
        Assert.Distinct(entries);
    }

    [Fact]
    private void Create_CreateLogEntryWithEmptySpaceKeyOnDelete_ThrowsArgumentException()
        => Assert.Throws<ArgumentException>(() => AnnotationLogEntry.Create(Guid.NewGuid() , 0 , LogEntryOperation.Delete , "" , null));

    [Fact]
    private void Create_CreateLogEntryWithNegativeTerm_ThrowsArgumentOutOfRangeException()
        => Assert.Throws<ArgumentOutOfRangeException>(() => AnnotationLogEntry.Create(Guid.NewGuid() , -1 , LogEntryOperation.None , null , null));

    [Fact]
    private void Create_CreateLogEntryWithNullKeyOnDelete_ThrowsArgumentNullException()
        => Assert.Throws<ArgumentNullException>(() => AnnotationLogEntry.Create(Guid.NewGuid() , 0 , LogEntryOperation.Delete , null , null));

    [Fact]
    private void Create_CreateLogEntryWithPutOperation_ThrowInvalidOperationException()
        => Assert.Throws<InvalidOperationException>(() => AnnotationLogEntry.Create(Guid.NewGuid() , 0 , LogEntryOperation.Put , "test" , "1"));

    [Fact]
    private void Create_CreateLogEntryWithWhitespaceKeyOnDelete_ThrowsArgumentException()
        => Assert.Throws<ArgumentException>(() => AnnotationLogEntry.Create(Guid.NewGuid() , 0 , LogEntryOperation.Delete , "  " , null));

    [Fact]
    private void GetLogType_DistinctLogTypeForEachObjectType()
    {
        List<string> logTypes = [];
        IEnumerable<Type> subTypes = Assembly.GetExecutingAssembly().GetTypes().Where(t => t.IsSubclassOf(typeof(AnnotationLogEntry)) && !t.IsAbstract);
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
    private void MemberWiseEqualityCheck_WithDifferentGuid_True()
        => Assert.True(
            new AnnotationLogEntry(Guid.NewGuid() , 0 , LogEntryOperation.None , null)
               .MemberWiseEqualityCheck(new AnnotationLogEntry(Guid.NewGuid() , 0 , LogEntryOperation.None , null)));

    [Fact]
    private void MemberWiseEqualityCheck_WithDifferentKey_False()
        => Assert.False(
            new AnnotationLogEntry(Guid.NewGuid() , 0 , LogEntryOperation.Delete , "A")
               .MemberWiseEqualityCheck(new AnnotationLogEntry(Guid.NewGuid() , 0 , LogEntryOperation.Delete , "B")));

    [Fact]
    private void MemberWiseEqualityCheck_WithDifferentOperation_False()
        => Assert.False(
            new AnnotationLogEntry(Guid.NewGuid() , 0 , LogEntryOperation.None , null)
               .MemberWiseEqualityCheck(new AnnotationLogEntry(Guid.NewGuid() , 0 , LogEntryOperation.Delete , "A")));

    [Fact]
    private void MemberWiseEqualityCheck_WithDifferentTerm_False()
        => Assert.False(
            new AnnotationLogEntry(Guid.NewGuid() , 0 , LogEntryOperation.None , null)
               .MemberWiseEqualityCheck(new AnnotationLogEntry(Guid.NewGuid() , 1 , LogEntryOperation.None , null)));

    [Fact]
    private void MemberWiseEqualityCheck_WithDistinctGuid_True() => Assert.True(new AnnotationLogEntry().MemberWiseEqualityCheck(new AnnotationLogEntry()));

    [Theory]
    [InlineData(0)]
    [InlineData(0D)]
    [InlineData(true)]
    [InlineData("str")]
    private void MemberWiseEqualityCheck_WithNonLogEntry_False(object obj) => Assert.False(new AnnotationLogEntry().MemberWiseEqualityCheck(obj));

    [Fact]
    private void MemberWiseEqualityCheck_WithNullObject_False() => Assert.False(new AnnotationLogEntry().MemberWiseEqualityCheck(null));
}
