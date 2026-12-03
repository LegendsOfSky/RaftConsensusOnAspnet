using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Interfaces;

public delegate ILogEntry LogEntryParserDelegateHandler(Guid guidIn , int term , LogEntryOperation operation , string? key , string? serializedValue);

public interface ILogEntryParserRegister : ILogEntry
{
    /// <returns> what type of log entry can be created from the implemented class. </returns>
    public abstract static string GetLogType();

    /// <summary> Get static log entry parser in implemented class. </summary>
    /// <returns> Function delegate of the static parser. </returns>
    public abstract static LogEntryParserDelegateHandler GetParser();
}
