namespace Asyncomnia.Messaging.RabbitMQ.IntegrationTests.Infrastructure;

// Polls a condition until it is met. Exceptions thrown by the condition (e.g. broker is down)
// are treated as "not met yet" and reported when the timeout expires.
internal static class Eventually
{
    private static readonly TimeSpan PollingInterval = TimeSpan.FromMilliseconds(200);

    public static Task UntilAsync(Func<bool> condition, TimeSpan timeout, string because)
    {
        return UntilAsync(() => Task.FromResult(condition()), timeout, because);
    }

    public static async Task UntilAsync(Func<Task<bool>> condition, TimeSpan timeout, string because)
    {
        var deadline = DateTime.UtcNow + timeout;
        Exception? lastException = null;

        while (true)
        {
            try
            {
                if (await condition())
                {
                    return;
                }

                lastException = null;
            }
            catch (Exception exception)
            {
                lastException = exception;
            }

            if (DateTime.UtcNow >= deadline)
            {
                throw new TimeoutException($"Condition was not met within {timeout}: {because}", lastException);
            }

            await Task.Delay(PollingInterval);
        }
    }
}
