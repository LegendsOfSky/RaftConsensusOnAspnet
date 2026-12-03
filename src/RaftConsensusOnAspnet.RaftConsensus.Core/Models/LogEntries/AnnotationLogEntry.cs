using System.Diagnostics.CodeAnalysis;
using RaftConsensusOnAspnet.RaftConsensus.Core.Interfaces;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;

public record AnnotationLogEntry : ILogEntry , ILogEntryParserRegistrable
{
    public Guid Guid { get; }
    public string? LogType => GetLogType();
    public string? Key { get; }
    public int Term { get; }
    public LogEntryOperation Operation { get; }


    public AnnotationLogEntry()
    {
        Guid = Guid.NewGuid();
    }

    public AnnotationLogEntry(int term , LogEntryOperation operation , string? key) : this(Guid.NewGuid(), term , operation , key) { }

    public AnnotationLogEntry(Guid guid , int term , LogEntryOperation operation , string? key)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(term , 0);
        if (operation != LogEntryOperation.None && operation != LogEntryOperation.Delete)
            throw new InvalidOperationException();
        if (operation == LogEntryOperation.Delete)
            ArgumentException.ThrowIfNullOrWhiteSpace(key);

        (Guid , Term , Key) = (guid , term , key);
        Operation = operation;
    }


    public static AnnotationLogEntry Create(Guid guidIn , int term , LogEntryOperation operation , string? key , object? value)
        => new AnnotationLogEntry(guidIn , term , operation , key);

    /// <inheritdoc />
    public static string GetLogType() => "Annotation";

    /// <inheritdoc />
    [ExcludeFromCodeCoverage]
    public static ObjectInitializeDelegateHandler GetInitializer() => Create;

    /// <inheritdoc />
    [ExcludeFromCodeCoverage]
    public static LogEntryParserDelegateHandler GetParser() => Parse;

    public static AnnotationLogEntry Parse(
        Guid guidIn , int term , LogEntryOperation operation , string? key , string? serializedValue)
        => new AnnotationLogEntry(guidIn , term , operation , key);

    /// <inheritdoc />
    public static Type? GetValueType() => null;

    /// <inheritdoc />
    public override int GetHashCode() => HashCode.Combine(Guid);

    public bool MemberWiseEqualityCheck(object? obj)
    {
        if (obj is not AnnotationLogEntry other)
            return false;

        bool identical = true;
        identical &= Term      == other.Term;
        identical &= Operation == other.Operation;
        identical &= Key       == other.Key;
        return identical;
    }

    /// <inheritdoc />
    [ExcludeFromCodeCoverage]
    public override string ToString()
        // ReSharper disable once SwitchExpressionHandlesSomeKnownEnumValuesWithExceptionInDefault
        => Operation switch
           {
               LogEntryOperation.Delete => $"Term {Term}: Delete <{Key}>" ,
               LogEntryOperation.None   => $"Term {Term}: No operation" ,
               _                        => throw new ArgumentOutOfRangeException() ,
           };
}
