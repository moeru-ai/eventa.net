namespace Eventa.Internal.Invoke;

/// <summary>
/// Retains a bounded FIFO set of aborted invocation identifiers to correlate early aborts and
/// suppress late frames without exposing diagnostic or observability callbacks.
/// </summary>
internal sealed class AbortTracker
{
    /// <summary>
    /// The P0 retention limit for abort tombstones per handler invocation state.
    /// </summary>
    internal const int DefaultCapacity = 1_024;

    private readonly HashSet<string> _aborted = new(StringComparer.Ordinal);
    private readonly Queue<string> _oldestFirst = new();
    private readonly int _capacity;

    /// <summary>
    /// Initializes an abort tracker with the specified maximum tombstone capacity.
    /// </summary>
    /// <param name="capacity">The maximum number of aborted invocation identifiers retained.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="capacity"/> is zero or negative.</exception>
    public AbortTracker(int capacity = DefaultCapacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        _capacity = capacity;
    }

    /// <summary>
    /// Gets the number of currently retained abort tombstones.
    /// </summary>
    public int Count => _aborted.Count;

    /// <summary>
    /// Records <paramref name="invokeId"/> as aborted, evicting the oldest retained identifier when
    /// capacity is exceeded. Recording an already-retained identifier is a no-op.
    /// </summary>
    /// <param name="invokeId">The non-empty invocation identifier to record.</param>
    /// <exception cref="ArgumentException"><paramref name="invokeId"/> is null or empty.</exception>
    public void Record(string invokeId)
    {
        ArgumentException.ThrowIfNullOrEmpty(invokeId);

        if (_aborted.Contains(invokeId)) return;

        if (_aborted.Count == _capacity)
        {
            _aborted.Remove(_oldestFirst.Dequeue());
        }

        _aborted.Add(invokeId);
        _oldestFirst.Enqueue(invokeId);
    }

    /// <summary>
    /// Determines whether <paramref name="invokeId"/> currently has a retained abort tombstone.
    /// </summary>
    /// <param name="invokeId">The invocation identifier to look up.</param>
    /// <returns><see langword="true"/> if an abort tombstone is currently retained; otherwise <see langword="false"/>.</returns>
    public bool Contains(string invokeId)
    {
        return _aborted.Contains(invokeId);
    }
}

/// <summary>
/// Retains a bounded FIFO set of recently settled invocation identifiers for late-frame
/// suppression, kept separate from <see cref="AbortTracker"/> so normal completions cannot
/// evict early-abort tombstones.
/// </summary>
internal sealed class BoundedIdSet
{
    private readonly HashSet<string> _ids = new(StringComparer.Ordinal);
    private readonly Queue<string> _oldestFirst = new();
    private readonly int _capacity;

    /// <summary>
    /// Initializes a bounded invocation identifier set with the specified capacity.
    /// </summary>
    /// <param name="capacity">The maximum number of settled invocation identifiers retained.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="capacity"/> is zero or negative.</exception>
    public BoundedIdSet(int capacity = AbortTracker.DefaultCapacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        _capacity = capacity;
    }

    /// <summary>
    /// Records <paramref name="invokeId"/> as settled, evicting the oldest entry when capacity is
    /// exceeded. Recording an already-retained identifier is a no-op.
    /// </summary>
    /// <param name="invokeId">The invocation identifier to record.</param>
    public void Record(string invokeId)
    {
        if (_ids.Contains(invokeId)) return;

        if (_ids.Count == _capacity)
        {
            _ids.Remove(_oldestFirst.Dequeue());
        }

        _ids.Add(invokeId);
        _oldestFirst.Enqueue(invokeId);
    }

    /// <summary>
    /// Determines whether <paramref name="invokeId"/> is currently retained in the settled set.
    /// </summary>
    /// <param name="invokeId">The invocation identifier to look up.</param>
    /// <returns><see langword="true"/> if retained; otherwise <see langword="false"/>.</returns>
    public bool Contains(string invokeId)
    {
        return _ids.Contains(invokeId);
    }
}
