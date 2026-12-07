using System.Diagnostics.CodeAnalysis;

namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Discriminated two-branch response wrapper for multi-response Request/Response contracts (<c>FR-031</c>).
/// </summary>
/// <typeparam name="T1">First possible response type.</typeparam>
/// <typeparam name="T2">Second possible response type.</typeparam>
public sealed class Response<T1, T2>
    where T1 : class
    where T2 : class
{
    private readonly Response<T1>? _first;
    private readonly Response<T2>? _second;

    /// <summary>Initializes a response populated with <typeparamref name="T1"/>.</summary>
    public Response(Response<T1> first)
    {
        ArgumentNullException.ThrowIfNull(first);
        _first = first;
    }

    /// <summary>Initializes a response populated with <typeparamref name="T2"/>.</summary>
    public Response(Response<T2> second)
    {
        ArgumentNullException.ThrowIfNull(second);
        _second = second;
    }

    /// <summary>Checks whether this response carries a payload of type <typeparamref name="T"/>.</summary>
    public bool Is<T>([NotNullWhen(true)] out Response<T>? result)
        where T : class
    {
        if (typeof(T) == typeof(T1) && _first is Response<T> firstMatch)
        {
            result = firstMatch;
            return true;
        }

        if (typeof(T) == typeof(T2) && _second is Response<T> secondMatch)
        {
            result = secondMatch;
            return true;
        }

        result = null;
        return false;
    }
}
