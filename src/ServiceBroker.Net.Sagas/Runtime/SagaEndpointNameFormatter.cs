using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Sagas.Runtime;

/// <summary>
/// Derives convention receive endpoint names for saga state machines by stripping the
/// <c>StateMachine</c> suffix and formatting the result as kebab-case (for example,
/// <c>OrderStateMachine</c> -&gt; <c>order</c>).
/// </summary>
internal static class SagaEndpointNameFormatter
{
    private const string StateMachineSuffix = "StateMachine";

    /// <summary>
    /// Formats the default convention endpoint name for <paramref name="stateMachineType"/>.
    /// </summary>
    public static string FormatEndpointName(Type stateMachineType)
    {
        ArgumentNullException.ThrowIfNull(stateMachineType);

        string name = stateMachineType.Name;
        if (name.Length > StateMachineSuffix.Length
            && name.EndsWith(StateMachineSuffix, StringComparison.Ordinal))
        {
            name = name[..^StateMachineSuffix.Length];
        }

        return DefaultMessageTypeNameFormatter.ToKebabCase(name);
    }
}
