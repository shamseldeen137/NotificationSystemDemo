namespace NotificationSystemDemo.BuildingBlocks.Observability;

using System.Diagnostics;

/// <summary>
/// Helper class for custom activity (span) creation and management.
/// Simplifies adding distributed tracing to application code.
/// </summary>
public static class ActivityHelper
{
    /// <summary>
    /// Creates a new activity with the given operation name.
    /// </summary>
    /// <param name="operationName">The name of the operation being traced.</param>
    /// <returns>An activity span, or null if tracing is not enabled.</returns>
    public static Activity? StartActivity(string operationName)
    {
        var activity = new Activity(operationName);
        activity.Start();
        return activity;
    }

    /// <summary>
    /// Sets a tag on the activity.
    /// </summary>
    /// <param name="activity">The activity.</param>
    /// <param name="key">The tag key.</param>
    /// <param name="value">The tag value.</param>
    public static void SetTag(this Activity? activity, string key, object? value)
    {
        if (activity != null)
        {
            activity.SetTag(key, value);
        }
    }

    /// <summary>
    /// Adds an event to the activity.
    /// </summary>
    /// <param name="activity">The activity.</param>
    /// <param name="eventName">The event name.</param>
    /// <param name="tags">Optional tags for the event.</param>
    public static void RecordEvent(this Activity? activity, string eventName, ActivityTagsCollection? tags = null)
    {
        if (activity != null)
        {
            activity.AddEvent(new ActivityEvent(eventName, tags: tags));
        }
    }

    /// <summary>
    /// Sets exception information on the activity.
    /// </summary>
    /// <param name="activity">The activity.</param>
    /// <param name="exception">The exception.</param>
    public static void RecordException(this Activity? activity, Exception exception)
    {
        if (activity != null)
        {
            activity.SetTag("exception.type", exception.GetType().FullName);
            activity.SetTag("exception.message", exception.Message);
            activity.SetTag("exception.stacktrace", exception.StackTrace);
            activity.RecordEvent("exception", new ActivityTagsCollection
            {
                { "exception.type", exception.GetType().FullName },
                { "exception.message", exception.Message }
            });
        }
    }

    /// <summary>
    /// Executes a function within an activity span.
    /// </summary>
    /// <param name="operationName">The name of the operation.</param>
    /// <param name="func">The function to execute.</param>
    /// <returns>The result of the function.</returns>
    public static T ExecuteWithActivity<T>(string operationName, Func<Activity?, T> func)
    {
        using var activity = StartActivity(operationName);
        try
        {
            return func(activity);
        }
        catch (Exception ex)
        {
            activity.RecordException(ex);
            throw;
        }
    }

    /// <summary>
    /// Executes an async function within an activity span.
    /// </summary>
    /// <param name="operationName">The name of the operation.</param>
    /// <param name="func">The async function to execute.</param>
    /// <returns>The result of the async function.</returns>
    public static async Task<T> ExecuteWithActivityAsync<T>(string operationName, Func<Activity?, Task<T>> func)
    {
        using var activity = StartActivity(operationName);
        try
        {
            return await func(activity);
        }
        catch (Exception ex)
        {
            activity.RecordException(ex);
            throw;
        }
    }

    /// <summary>
    /// Executes an async function within an activity span.
    /// </summary>
    /// <param name="operationName">The name of the operation.</param>
    /// <param name="func">The async function to execute.</param>
    /// <returns>A task representing the async operation.</returns>
    public static async Task ExecuteWithActivityAsync(string operationName, Func<Activity?, Task> func)
    {
        using var activity = StartActivity(operationName);
        try
        {
            await func(activity);
        }
        catch (Exception ex)
        {
            activity.RecordException(ex);
            throw;
        }
    }
}
