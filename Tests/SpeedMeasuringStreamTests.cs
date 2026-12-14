// Copyright (C) 2026, The Duplicati Team
// https://duplicati.com, hello@duplicati.com
// 
// Permission is hereby granted, free of charge, to any person obtaining a 
// copy of this software and associated documentation files (the "Software"), 
// to deal in the Software without restriction, including without limitation 
// the rights to use, copy, modify, merge, publish, distribute, sublicense, 
// and/or sell copies of the Software, and to permit persons to whom the 
// Software is furnished to do so, subject to the following conditions:
// 
// The above copyright notice and this permission notice shall be included in 
// all copies or substantial portions of the Software.
// 
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS 
// OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, 
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE 
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER 
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING 
// FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER 
// DEALINGS IN THE SOFTWARE.


using Duplicati.StreamUtil;

namespace Tests;

/// <summary>
/// Tests the speeds a <see cref="SpeedMeasuringStream"/> reports, on a clock the test moves
/// </summary>
public class SpeedMeasuringStreamTests
{
    private TimeSpan _now;
    private SpeedMeasuringStream _stream = null!;

    [SetUp]
    public void SetUp()
    {
        _now = TimeSpan.Zero;
        _stream = new SpeedMeasuringStream(new MemoryStream(), true, () => _now);
    }

    [TearDown]
    public void TearDown()
        => _stream.Dispose();

    private void WriteAt(double seconds, int bytes)
    {
        _now = TimeSpan.FromSeconds(seconds);
        _stream.Write(new byte[bytes], 0, bytes);
    }

    private long RecentAt(double seconds)
    {
        _now = TimeSpan.FromSeconds(seconds);
        return _stream.RecentBytesPerSecond;
    }

    private long TotalAt(double seconds)
    {
        _now = TimeSpan.FromSeconds(seconds);
        return _stream.TotalBytesPerSecond;
    }

    [Test]
    public void RecentSpeedOfASteadyTransfer()
    {
        for (var second = 0; second <= 5; second++)
            WriteAt(second + 0.5, 1000);

        Assert.That(RecentAt(6.5), Is.EqualTo(1000));
    }

    [Test]
    public void RecentSpeedKeepsTheSecondBeforeAGap()
    {
        WriteAt(0.5, 1000);
        WriteAt(1.5, 1000);
        WriteAt(2.5, 1000);
        // Nothing in second 3
        WriteAt(4.5, 1000);

        // Seconds 1 to 4 are complete: 1000, 1000, 0 and 1000
        Assert.That(RecentAt(5.5), Is.EqualTo(750));
    }

    [Test]
    public void RecentSpeedLeavesOutTheCurrentSecondWhenTheWindowIsFull()
    {
        for (var second = 0; second <= 14; second++)
            WriteAt(second + 0.5, 1000);
        WriteAt(15.2, 50000);

        Assert.That(RecentAt(15.5), Is.EqualTo(1000));
    }

    [Test]
    public void RecentSpeedIsZeroAfterTheTransferStops()
    {
        for (var second = 0; second <= 11; second++)
            WriteAt(second + 0.5, 1000);

        Assert.That(RecentAt(25.5), Is.EqualTo(0));
    }

    [Test]
    public void RecentSpeedAfterALongStallCountsTheNewData()
    {
        for (var second = 0; second <= 3; second++)
            WriteAt(second + 0.5, 1000);
        WriteAt(10.5, 1000);
        WriteAt(11.5, 1000);

        // The window is seconds 3 to 11, with data in seconds 3, 10 and 11
        Assert.That(RecentAt(12.5), Is.EqualTo(3000 / 9));
    }

    [Test]
    public void TotalSpeedCountsTheWholeTimeAcrossALongStall()
    {
        WriteAt(0.5, 1000);
        WriteAt(10.5, 1000);

        Assert.That(TotalAt(10.5), Is.EqualTo((long)(2000 / 10.5)));
    }
}
