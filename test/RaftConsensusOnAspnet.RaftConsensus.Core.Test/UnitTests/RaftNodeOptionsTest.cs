namespace RaftConsensusOnAspnet.RaftConsensus.Core.Test.UnitTests;

public class RaftNodeOptionsTest
{
    [Fact]
    private void RaftNodeOptions_SetPropertyDatabaseDirectoryWithEmpty_ThrowsArgumentException()
    {
        RaftNodeOptions options = new RaftNodeOptions();
        Assert.Throws<ArgumentException>(() => options.DatabaseDirectory = string.Empty);
    }

    [Fact]
    private void RaftNodeOptions_SetPropertyDatabaseDirectoryWithInvalidCharacters_ThrowsArgumentException()
    {
        RaftNodeOptions options = new RaftNodeOptions();
        foreach (char c in Path.GetInvalidPathChars())
            Assert.Throws<ArgumentException>(() => options.DatabaseDirectory = $"{c}");
    }

    [Fact]
    private void RaftNodeOptions_SetPropertyDatabaseDirectoryWithValidCharacters_Success()
    {
        const string TestDirectoryName = "test";

        RaftNodeOptions options = new RaftNodeOptions
        {
            DatabaseDirectory = TestDirectoryName ,
        };
        Assert.Equal(TestDirectoryName , options.DatabaseDirectory);
    }

    [Fact]
    private void RaftNodeOptions_SetPropertyElectionTimeoutIntervalOutsideValidRange_ThrowsArgumentException()
    {
        const int MinTestInterval = -1;  // Lower this value to cover more test, but will take noticeable more time.

        RaftNodeOptions options = new RaftNodeOptions();
        for (long i = MinTestInterval; i < RaftNode.MinElectionTimeoutInterval; i++)
            Assert.Throws<ArgumentOutOfRangeException>(() => options.ElectionTimeOutInterval = (int)i);
    }

    [Fact]
    private void RaftNodeOptions_SetPropertyElectionTimeoutIntervalWithinValidRange_Success()
    {
        const int ExcludeRangeLowerBound = RaftNode.MinElectionTimeoutInterval + 5000;
        const int ExcludeRangeUpperBound = int.MaxValue - 5000;

        RaftNodeOptions options = new RaftNodeOptions();
        for (long i = RaftNode.MinElectionTimeoutInterval; i <= ExcludeRangeLowerBound; i++)
        {
            options.ElectionTimeOutInterval = (int)i;
            Assert.Equal(i , options.ElectionTimeOutInterval);
        }
        for (long i = ExcludeRangeUpperBound; i <= int.MaxValue; i++)
        {
            options.ElectionTimeOutInterval = (int)i;
            Assert.Equal(i , options.ElectionTimeOutInterval);
        }
    }

    [Fact]
    private void RaftNodeOptions_SetPropertyHeartBeatIntervalOutsideValidRange_ThrowsArgumentException()
    {
        const int MinTestInterval = -1;  // Lower this value to cover more test, but will take noticeable more time.

        RaftNodeOptions options = new RaftNodeOptions();
        for (long i = MinTestInterval; i < RaftNode.MinHeartBeatInterval; i++)
            Assert.Throws<ArgumentOutOfRangeException>(() => options.HeartBeatInterval = (int)i);
    }

    [Fact]
    private void RaftNodeOptions_SetPropertyHeartBeatIntervalWithinValidRange_Success()
    {
        const int ExcludeRangeLowerBound = RaftNode.MinHeartBeatInterval + 5000;
        const int ExcludeRangeUpperBound = int.MaxValue - 5000;

        RaftNodeOptions options = new RaftNodeOptions();
        for (long i = RaftNode.MinHeartBeatInterval; i <= ExcludeRangeLowerBound; i++)
        {
            options.HeartBeatInterval = (int)i;
            Assert.Equal(i , options.HeartBeatInterval);
        }
        for (long i = ExcludeRangeUpperBound; i <= int.MaxValue; i++)
        {
            options.HeartBeatInterval = (int)i;
            Assert.Equal(i , options.HeartBeatInterval);
        }
    }

    [Fact]
    private void RaftNodeOptions_SetPropertyNodeCountOutsideValidRange_ThrowsArgumentException()
    {
        const int MinTestInterval = -1;  // Lower this value to cover more test, but will take noticeable more time.

        RaftNodeOptions options = new RaftNodeOptions();
        for (long i = MinTestInterval; i < RaftNode.MinNodeCount; i++)
            Assert.Throws<ArgumentOutOfRangeException>(() => options.NodeCount = (int)i);
    }

    [Fact]
    private void RaftNodeOptions_SetPropertyNodeCountWithinValidRange_Success()
    {
        const int ExcludeRangeLowerBound = RaftNode.MinNodeCount + 500;
        const int ExcludeRangeUpperBound = int.MaxValue - 500;

        RaftNodeOptions options = new RaftNodeOptions();
        for (long i = RaftNode.MinHeartBeatInterval; i <= ExcludeRangeLowerBound; i++)
        {
            options.NodeCount = (int)i;
            Assert.Equal(i , options.NodeCount);
        }
        for (long i = ExcludeRangeUpperBound; i <= int.MaxValue; i++)
        {
            options.NodeCount = (int)i;
            Assert.Equal(i , options.NodeCount);
        }
    }

    [Fact]
    private void RaftNodeOptions_SetPropertyNodeIdWithEmptyGuid_ThrowsArgumentException()
    {
        RaftNodeOptions options = new RaftNodeOptions();
        Assert.Throws<ArgumentException>(() => options.NodeId = Guid.Empty);
    }
}
