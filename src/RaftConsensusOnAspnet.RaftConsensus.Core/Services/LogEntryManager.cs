using System.Reflection;
using RaftConsensusOnAspnet.RaftConsensus.Core.Interfaces;
using RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Services;

public static class LogEntryManager
{
    private static readonly Dictionary<Type , ObjectInitializeDelegateHandler> s_initializers = new Dictionary<Type , ObjectInitializeDelegateHandler>();
    private static readonly Dictionary<string , LogEntryParserDelegateHandler> s_parsers = new Dictionary<string , LogEntryParserDelegateHandler>();


    static LogEntryManager()
    {
        IEnumerable<Type> subTypes = Assembly.GetExecutingAssembly().GetTypes()
           .Where(t => typeof(ILogEntryParserRegistrable).IsAssignableFrom(t) && t is { IsAbstract: false , IsInterface: false });
        foreach (Type type in subTypes)
        {
            /* Find parser methods and add to s_parsers list. */
            MethodInfo? getLogTypeMethod = type.GetMethod("GetLogType" , BindingFlags.Static | BindingFlags.Public);
            string logType = getLogTypeMethod?.Invoke(null , null) as string
                ?? throw new MissingMethodException(type.FullName , nameof(ILogEntryParserRegistrable.GetLogType));
            MethodInfo? getParserMethod = type.GetMethod("GetParser" , BindingFlags.Static | BindingFlags.Public);
            LogEntryParserDelegateHandler parserFunction = getParserMethod?.Invoke(null , null) as LogEntryParserDelegateHandler
                ?? throw new MissingMethodException(type.FullName , nameof(ILogEntryParserRegistrable.GetParser));
            try { s_parsers.Add(logType , parserFunction); }
            catch (ArgumentException e)
            {
                throw new AmbiguousMatchException($"Multiple parsers for type {logType}" , e);
            }

            /* Find initializer methods and add to s_initializers list. */
            MethodInfo? getValueTypeMethod = type.GetMethod("GetValueType" , BindingFlags.Static | BindingFlags.Public);
            Type? valueType = getValueTypeMethod?.Invoke(null , null) as Type;
            if (valueType is not null)
            {
                MethodInfo? getInitializerMethod = type.GetMethod("GetInitializer" , BindingFlags.Static | BindingFlags.Public);
                ObjectInitializeDelegateHandler initializer = getInitializerMethod?.Invoke(null , null) as ObjectInitializeDelegateHandler
                    ?? throw new MissingMethodException(type.FullName , nameof(ILogEntryParserRegistrable.GetInitializer));
                try { s_initializers.Add(valueType , initializer); }
                catch (ArgumentException e)
                {
                    throw new AmbiguousMatchException($"Multiple initializer for type {logType}" , e);
                }
            }
        }
    }


    public static ILogEntry CreateLogEntry(Guid guidIn , int term , LogEntryOperation operation , string? key , object? value)
        => value is null
            ? new AnnotationLogEntry(guidIn , term , operation , key)
            : s_initializers.TryGetValue(value.GetType() , out ObjectInitializeDelegateHandler? initializer)
                ? initializer.Invoke(guidIn , term , operation , key , value)
                : throw new NotSupportedException("The value type is not supported");

    public static ILogEntry Parse(string logType ,
                                  Guid guidIn , int term , LogEntryOperation operation , string? key , string? serializedValue)
        => s_parsers.TryGetValue(logType , out LogEntryParserDelegateHandler? parser)
                ? parser.Invoke(guidIn , term , operation , key , serializedValue)
                : throw new NotSupportedException();
}
