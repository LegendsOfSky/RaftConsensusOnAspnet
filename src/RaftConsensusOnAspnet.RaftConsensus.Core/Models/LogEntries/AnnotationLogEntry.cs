using System.Reflection;
using System.Runtime.CompilerServices;
using RaftConsensusOnAspnet.RaftConsensus.Core.Interfaces;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;

public class AnnotationLogEntry : ILogEntry , ILogEntryParserRegistrable
{
    public Guid Guid { get; }
    public string? LogType => GetLogType();
    public string? Key { get; }
    public int Term { get; internal set; }  // TODO remove internal set
    public LogEntryOperation Operation { get; }

    protected static readonly Dictionary<string , Func<Guid , int , LogEntryOperation , string , string? , string? , AnnotationLogEntry>> s_parsingFunctions = [];


    static AnnotationLogEntry()
    {
        IEnumerable<Type> subTypes = Assembly.GetExecutingAssembly().GetTypes().Where(t => t.IsSubclassOf(typeof(AnnotationLogEntry)) && !t.IsAbstract);
        foreach (Type type in subTypes)
            RuntimeHelpers.RunClassConstructor(type.TypeHandle);
    }

    public AnnotationLogEntry()
    {
        Guid = Guid.NewGuid();
    }

    public AnnotationLogEntry(Guid guid , int term , LogEntryOperation operation , string? key)
    {
        (Guid , Term , Key) = (guid , term , key);
        if (operation != LogEntryOperation.None && operation != LogEntryOperation.Delete)
            throw new InvalidOperationException();
        Operation = operation;
    }


    public static AnnotationLogEntry Create(Guid guidIn , int term , LogEntryOperation operation , string? key , object? value)
        => new AnnotationLogEntry(guidIn , term , operation , key);

    /// <inheritdoc />
    public static string GetLogType() => "Annotation";

    /// <inheritdoc />
    public static ObjectInitializeDelegateHandler GetInitializer() => Create;

    /// <inheritdoc />
    public static LogEntryParserDelegateHandler GetParser() => Parse;

    public static AnnotationLogEntry Parse(
        Guid guidIn , int term , LogEntryOperation operation , string? key , string? serializedValue)
        => new AnnotationLogEntry(guidIn , term , operation , key);

    /// <inheritdoc />
    public static Type? GetValueType() => null;

    /// <inheritdoc />
    public override bool Equals(object? obj)
    {
        return obj is AnnotationLogEntry comparingEntry
            && Guid      == comparingEntry.Guid
            && Term      == comparingEntry.Term
            && Key       == comparingEntry.Key
            && Operation == comparingEntry.Operation;
    }

    /// <inheritdoc />
    public override int GetHashCode() => HashCode.Combine(Guid);

    public bool MemberWiseEqualityCheck(object? obj)
    {
        if (obj is not AnnotationLogEntry other)
            return false;

        bool identical = true;
        identical &= Term      == other.Term;
        identical &= Operation == other.Operation;
        return identical;
    }

    /// <inheritdoc />
    public override string ToString()
        // ReSharper disable once SwitchExpressionHandlesSomeKnownEnumValuesWithExceptionInDefault
        => Operation switch
           {
               LogEntryOperation.Delete => $"Term {Term}: Delete <{Key}>" ,
               LogEntryOperation.None   => $"Term {Term}: No operation" ,
               _                        => throw new ArgumentOutOfRangeException() ,
           };
}
