using System.Reflection;
using RaftConsensusOnAspnet.RaftConsensus.Core.Interfaces;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Services;

public static class LogEntryParser
{
    private static readonly Dictionary<string , LogEntryParserDelegateHandler> s_parsers = new Dictionary<string , LogEntryParserDelegateHandler>();


    static LogEntryParser()
    {
        IEnumerable<Type> subTypes = Assembly.GetExecutingAssembly().GetTypes()
           .Where(t => typeof(ILogEntryParserRegistrable).IsAssignableFrom(t) && t is { IsAbstract: false , IsInterface: false });
        foreach (Type type in subTypes)
        {
            MethodInfo? getLogTypeMethod = type.GetMethod("GetLogType" , BindingFlags.Static | BindingFlags.Public);
            string logType = getLogTypeMethod?.Invoke(null, null) as string
                    ?? throw new MissingMethodException(type.FullName , nameof(ILogEntryParserRegistrable.GetLogType));

            MethodInfo? getParserMethod = type.GetMethod("GetParser" , BindingFlags.Static | BindingFlags.Public);
            LogEntryParserDelegateHandler parserFunction = getParserMethod?.Invoke(null, null) as LogEntryParserDelegateHandler
                    ?? throw new MissingMethodException(type.FullName , nameof(ILogEntryParserRegistrable.GetParser));

            s_parsers.Add(logType , parserFunction);
        }
    }


    public static ILogEntry Parse(string logType ,
                                  Guid guidIn , int term , LogEntryOperation operation , string? key , string? serializedValue)
        => s_parsers.TryGetValue(logType , out LogEntryParserDelegateHandler? parser)
                ? parser.Invoke(guidIn , term , operation , key , serializedValue)
                : throw new NotSupportedException();
}
