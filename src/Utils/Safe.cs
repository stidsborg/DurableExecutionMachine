namespace DurableExecutionMachine.Utils;

internal static class Safe
{
    public static T Try<T>(Func<T> f, Func<Exception, T> onError)
    {
        try
        {
            return f();
        }
        catch (Exception ex)
        {
            return onError(ex);
        }
    }

    // an exception is thrown away
    public static void Try(Action f)
    {
        try
        {
            f();
        }
        catch
        {
            // ignored
        }
    }

    // an exception is thrown away, also one from the task
    public static async Task Try(Func<Task> f)
    {
        try
        {
            await f();
        }
        catch
        {
            // ignored
        }
    }
}