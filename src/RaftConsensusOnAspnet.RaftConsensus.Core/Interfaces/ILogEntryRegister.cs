using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Interfaces;

public delegate ILogEntry LogEntryParserDelegateHandler(Guid guidIn , int term , LogEntryOperation operation , string? key , string? serializedValue);
public delegate ILogEntry ObjectInitializeDelegateHandler(Guid guidIn , int term , LogEntryOperation operation , string? key , object? value);

public interface ILogEntryParserRegistrable
{
    /// <returns> Return the function of the log or the type of value can be stored in the log. </returns>
    public abstract static string GetLogType();

    /// <summary> Get static method for creating new object. </summary>
    public abstract static ObjectInitializeDelegateHandler GetInitializer();

    /// <summary> Get static log entry parser in implemented class. </summary>
    /// <returns> Function delegate of the static parser. </returns>
    public abstract static LogEntryParserDelegateHandler GetParser();

    /// <returns> The type of the stored value. Null if it is descriptive log. </returns>
    public abstract static Type? GetValueType();
}
