using Microsoft.Extensions.Time.Testing;

namespace Cohort.Tests.Support;

// Thin subclass of Microsoft.Extensions.Time.Testing.FakeTimeProvider that delegates all
// clock and timer mechanics to the official library while signalling when a worker
// registers or reschedules an active timer, so tests advance time only after the worker is
// parked on its next wait.
internal sealed class ObservableFakeTimeProvider(DateTimeOffset start) : FakeTimeProvider(start)
{
    private readonly object _gate = new();
    private int _registrations;
    private TaskCompletionSource? _signal;

    public int TimerRegistrations
    {
        get
        {
            lock (_gate)
            {
                return _registrations;
            }
        }
    }

    public async Task WaitForTimerRegistrationAsync(int expectedCount, TimeSpan timeout)
    {
        while (true)
        {
            TaskCompletionSource signal;
            lock (_gate)
            {
                if (_registrations >= expectedCount)
                {
                    return;
                }

                signal = _signal ??= new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
            }

            await signal.Task.WaitAsync(timeout);
        }
    }

    public override ITimer CreateTimer(
        TimerCallback callback,
        object? state,
        TimeSpan dueTime,
        TimeSpan period
    )
    {
        var inner = base.CreateTimer(callback, state, dueTime, period);
        if (dueTime != Timeout.InfiniteTimeSpan)
        {
            RecordRegistration();
        }

        return new ObservingTimer(this, inner);
    }

    private void RecordRegistration()
    {
        TaskCompletionSource? signal;
        lock (_gate)
        {
            _registrations++;
            signal = _signal;
            _signal = null;
        }

        signal?.TrySetResult();
    }

    private sealed class ObservingTimer(ObservableFakeTimeProvider owner, ITimer inner) : ITimer
    {
        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            var changed = inner.Change(dueTime, period);
            if (changed && dueTime != Timeout.InfiniteTimeSpan)
            {
                owner.RecordRegistration();
            }

            return changed;
        }

        public void Dispose() => inner.Dispose();

        public ValueTask DisposeAsync() => inner.DisposeAsync();
    }
}
