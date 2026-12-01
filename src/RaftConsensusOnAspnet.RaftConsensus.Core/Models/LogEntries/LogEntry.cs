using System.Reflection;
using System.Runtime.CompilerServices;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;

public record LogEntry
{
    public int Term { get; protected set; }
    public string? Key { get; protected set; }
    public LogEntryOperation Operation { get; protected set; }

    public const string LogType = "NonValue";

    protected static readonly Dictionary<string , Func<Guid , int , LogEntryOperation , string , string? , string? , LogEntry>> s_parsingFunctions = [];

    internal Guid Guid;


    static LogEntry()
    {
        IEnumerable<Type> subTypes = Assembly.GetExecutingAssembly().GetTypes().Where(t => t.IsSubclassOf(typeof(LogEntry)) && !t.IsAbstract);
        foreach (Type type in subTypes)
            RuntimeHelpers.RunClassConstructor(type.TypeHandle);
    }

    public LogEntry()
    {
        Guid = Guid.NewGuid();
    }

    public LogEntry(int term , LogEntryOperation operation , string? key) : this(Guid.NewGuid() ,  term , operation , key) { }

    public LogEntry(Guid guid , int term , LogEntryOperation operation , string? key)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(term , 0);

        (Guid , Term) = (guid , term);
        if (operation != LogEntryOperation.None && operation != LogEntryOperation.Delete)
            throw new InvalidOperationException();
        if (operation == LogEntryOperation.Delete)
            ArgumentException.ThrowIfNullOrWhiteSpace(key);
        (Operation , Key) = (operation , key);
    }


    public static LogEntry Parse(
        Guid guidIn , int term , LogEntryOperation operation , string logType , string? key , string? serializedValue)
    {
        if (logType == LogType)
            return new LogEntry(guidIn , term , operation , key);

        if (!s_parsingFunctions.TryGetValue(logType , out Func<Guid , int , LogEntryOperation , string , string? , string? , LogEntry>? parsingFunction))
            throw new FormatException();

        return parsingFunction.Invoke(guidIn , term , operation , logType , key , serializedValue);
    }

    public bool MemberWiseEqualityCheck(object? obj)
    {
        if (obj is not LogEntry other)
            return false;

        bool identical = true;
        identical &= Term      == other.Term;
        identical &= Operation == other.Operation;
        identical &= Key       == other.Key;
        return identical;
    }

    public virtual string GetLogType() => LogType;

    /// <inheritdoc />
    public override int GetHashCode() => HashCode.Combine(Guid);

    public virtual object? GetValue() => throw new NotSupportedException();

    public virtual string? SerializeValue() => null;

    /// <inheritdoc />
    public override string ToString() => $"Term {Term}: None";
}
