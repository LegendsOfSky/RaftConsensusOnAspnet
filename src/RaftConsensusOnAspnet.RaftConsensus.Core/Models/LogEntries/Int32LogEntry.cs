using RaftConsensusOnAspnet.RaftConsensus.Core.Interfaces;


namespace RaftConsensusOnAspnet.RaftConsensus.Core.Models.LogEntries;

public record Int32LogEntry : ILogEntryValue<int> , ILogEntryParserRegistrable
{
    public Guid Guid { get; }
    public string? Key { get; }
    public string? LogType => GetLogType();
    public LogEntryOperation Operation { get; }
    public int Term { get; }

    public int? Value { get; }


    public Int32LogEntry(int term , LogEntryOperation operation , string key , int? value)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(term , 0);
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        if (operation == LogEntryOperation.None)
            throw new ArgumentOutOfRangeException(nameof(operation));

        Term = term;
        Guid = Guid.NewGuid();
        (Operation , Key , Value) = (operation , key , value);
    }

    public Int32LogEntry(Guid guid , int term , LogEntryOperation operation , string? key , int? value)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(term , 0);
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        if (operation == LogEntryOperation.None)
            throw new ArgumentOutOfRangeException(nameof(operation));

        (Guid , Term) = (guid , term);
        (Operation , Key , Value) = (operation , key , value);
    }


    public static Int32LogEntry Create(Guid guidIn , int term , LogEntryOperation operation , string? key , object? value)
    {
        return value switch
        {
            null  => new Int32LogEntry(guidIn , term , operation , key , null) ,
            int i => new Int32LogEntry(guidIn , term , operation , key , i   ) ,
            _     => throw new ArgumentException($"Invalid type of value. Expect int but get {value.GetType()}" , nameof(value))
        };
    }

    public static string GetLogType() => "Int32";

    /// <inheritdoc />
    public static ObjectInitializeDelegateHandler GetInitializer() => Create;

    /// <inheritdoc />
    public static LogEntryParserDelegateHandler GetParser() => Parse;

    public static Int32LogEntry Parse(
        Guid guidIn , int term , LogEntryOperation operation , string? key , string? serializedValue)
        => key is null
            ? throw new ArgumentNullException(nameof(key))
            : operation is LogEntryOperation.None or LogEntryOperation.Delete
                ? new Int32LogEntry(guidIn , term , operation , key , null)
                : serializedValue is null
                    ? throw new ArgumentNullException(nameof(serializedValue))
                    : new Int32LogEntry(guidIn , term , operation , key , int.Parse(serializedValue));

    /// <inheritdoc />
    public static Type GetValueType() => typeof(int);

    /// <inheritdoc />
    public override int GetHashCode() => HashCode.Combine(Guid);

    public object? GetValue() => Value;

    /// <inheritdoc />
    public string? SerializeValue() => Value?.ToString();

    /// <inheritdoc />
    public override string ToString()
        => Operation switch
           {
               LogEntryOperation.Put    => $"Term {Term}: Put <{Key}: {Value}>" ,
               LogEntryOperation.Delete => $"Term {Term}: Delete <{Key}>" ,
               LogEntryOperation.None   => $"Term {Term}: No operation" ,
               _                        => throw new ArgumentOutOfRangeException() ,
           };
}
