using System.Diagnostics;

namespace Duplicati.StreamUtil;

/// <summary>
/// Stream that reports the speed of data transfer.
/// </summary>
public class SpeedMeasuringStream : WrappingStream
{
    /// <summary>
    /// The interval between each sample.
    /// </summary>
    private readonly long _sampleInterval = TimeSpan.FromSeconds(1).Ticks;
    /// <summary>
    /// The bytes transferred in each sample, where sample n is kept at index n modulo the length.
    /// </summary>
    private readonly long[] _samples = new long[10];
    /// <summary>
    /// The newest sample that has been written to.
    /// </summary>
    private long _sampleBucket = 0;
    /// <summary>
    /// The total number of bytes transferred.
    /// </summary>
    private long _totalBytes = 0;
    /// <summary>
    /// The time elapsed since the measurement started.
    /// </summary>
    private readonly Func<TimeSpan> _clock;
    /// <summary>
    /// The clock time at which the measurement started.
    /// </summary>
    private TimeSpan _startMeasureTime;

    /// <summary>
    /// Creates a new SpeedReportingStream.
    /// </summary>
    /// <param name="baseStream">The stream to wrap.</param>
    public SpeedMeasuringStream(Stream baseStream)
        : this(baseStream, true)
    {
    }

    /// <summary>
    /// Creates a new SpeedReportingStream.
    /// </summary>
    /// <param name="baseStream">The stream to wrap.</param>
    /// <param name="disposeBaseStream">Whether to dispose the base stream when this stream is disposed.</param>
    public SpeedMeasuringStream(Stream baseStream, bool disposeBaseStream)
        : this(baseStream, disposeBaseStream, Stopwatch.StartNew())
    {
    }

    /// <summary>
    /// Creates a new SpeedReportingStream that measures time with the given stopwatch.
    /// </summary>
    private SpeedMeasuringStream(Stream baseStream, bool disposeBaseStream, Stopwatch stopwatch)
        : this(baseStream, disposeBaseStream, () => stopwatch.Elapsed)
    {
    }

    /// <summary>
    /// Creates a new SpeedReportingStream that measures time with the given clock.
    /// </summary>
    /// <param name="baseStream">The stream to wrap.</param>
    /// <param name="disposeBaseStream">Whether to dispose the base stream when this stream is disposed.</param>
    /// <param name="clock">The clock, which must never go backwards.</param>
    internal SpeedMeasuringStream(Stream baseStream, bool disposeBaseStream, Func<TimeSpan> clock)
        : base(baseStream, disposeBaseStream)
    {
        _clock = clock;
        _startMeasureTime = clock();
    }

    /// <summary>
    /// The total number of bytes processed.
    /// </summary>
    public long BytesProcessed => _totalBytes;

    /// <summary>
    /// The total number of bytes processed per second.
    /// </summary>
    public long TotalBytesPerSecond
    {
        get
        {
            var seconds = (_clock() - _startMeasureTime).TotalSeconds;
            return seconds < 0.5 ? 0 : (long)(_totalBytes / seconds);
        }
    }

    /// <summary>
    /// The number of bytes processed per second in the recent window.
    /// </summary>
    public long RecentBytesPerSecond
    {
        get
        {
            // The window is the completed samples that are still kept.
            // The current sample is not complete, and the very first one started before the transfer did.
            var current = GetSampleBucket();
            var first = Math.Max(1, current - (_samples.Length - 1));
            var last = current - 1;
            if (last < first)
                return 0;

            // Samples after the newest one written to had no data
            var total = 0L;
            for (var bucket = first; bucket <= Math.Min(last, _sampleBucket); bucket++)
                total += _samples[bucket % _samples.Length];

            var seconds = (last - first + 1) * (double)_sampleInterval / TimeSpan.TicksPerSecond;
            return (long)(total / seconds);
        }
    }

    /// <summary>
    /// Calculates which sample bucket the current time falls into.
    /// </summary>
    /// <returns>The offset of the current sample.</returns>
    private long GetSampleBucket()
        => (_clock() - _startMeasureTime).Ticks / _sampleInterval;

    /// <summary>
    /// Adds a measurement to the samples.
    /// </summary>
    /// <param name="bytes">The number of bytes transferred.</param>
    private void AddMeasurement(long bytes)
    {
        var bucket = GetSampleBucket();
        _totalBytes += bytes;

        // Clear the samples that have passed since the last measurement, which had no data
        if (bucket > _sampleBucket)
        {
            if (bucket - _sampleBucket >= _samples.Length)
                Array.Fill(_samples, 0);
            else
                for (var i = _sampleBucket + 1; i <= bucket; i++)
                    _samples[i % _samples.Length] = 0;

            _sampleBucket = bucket;
        }

        _samples[_sampleBucket % _samples.Length] += bytes;
    }

    /// <summary>
    /// Resets the counters.
    /// </summary>
    public void ResetCounters()
    {
        _totalBytes = 0;
        _sampleBucket = 0;
        Array.Fill(_samples, 0);
        _startMeasureTime = _clock();
    }

    /// <inheritdoc/>
    public override int Read(byte[] buffer, int offset, int count)
    {
        var read = BaseStream.Read(buffer, offset, count);
        AddMeasurement(read);
        return read;
    }

    /// <inheritdoc/>
    public override void Write(byte[] buffer, int offset, int count)
    {
        BaseStream.Write(buffer, offset, count);
        AddMeasurement(count);
    }
}
