using System.ComponentModel.DataAnnotations;
using System.Diagnostics.CodeAnalysis;
using RaftConsensusOnAspnet.RaftConsensus.Core.Interfaces;


namespace RaftConsensusOnAspnet.RaftConsensus.Core;

public record RaftNodeOptions
{
    [ExcludeFromCodeCoverage]
    public ILogEntriesPersistentStorage? CustomLogEntriesPersistentStorage { get; set; }
    [ExcludeFromCodeCoverage]
    public IRaftNodeMetadataPersistentStorage? CustomRaftNodeMetadataPersistentStorage { get; set; }
    /// <summary> Where should build-in SQLite database file put at. </summary>
    public string DatabaseDirectory
    {
        get;
        set
        {
            if (value == "")
                throw new ArgumentException("Empty string is not allowed in directory name", nameof(DatabaseDirectory));
            if (value.ContainsAny(Path.GetInvalidPathChars()))
                throw new ArgumentException("Invalid path characters are not allowed in directory name", nameof(DatabaseDirectory));
            field = value;
        }
    } = "data";
    public int ElectionTimeOutInterval
    {
        get;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value , RaftNode.MinElectionTimeoutInterval);
            field = value;
        }
    }
    public int HeartBeatInterval
    {
        get;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value , RaftNode.MinHeartBeatInterval);
            field = value;
        }
    }
    public int NodeCount
    {
        get;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value , RaftNode.MinNodeCount);
            field = value;
        }
    }
    /// <exception cref="ArgumentException"> Throw if Guid.Empty (value: 00000000-0000-0000-0000-000000000000) is used as argument. </exception>
    public Guid NodeId
    {
        get;
        set
        {
            if (value == Guid.Empty)
                throw new ArgumentException("Cannot use empty Guid as node ID." , nameof(NodeId));
            field = value;
        }
    } = Guid.NewGuid();
    [ExcludeFromCodeCoverage]
    public bool RemoveExistData { get; set; } = false;
}
