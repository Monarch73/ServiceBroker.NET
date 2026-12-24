using Grpc.Core;
using ServiceBroker.Net.Service.Security;

namespace ServiceBroker.Net.Service.Grpc;

/// <summary>
/// Stores and retrieves the resolved <see cref="BrokerPrincipal"/> inside <see cref="ServerCallContext.UserState"/>.
/// </summary>
internal static class BrokerPrincipalCallContextExtensions
{
    private const string PrincipalUserStateKey = "ServiceBroker.Net.BrokerPrincipal";

    extension(ServerCallContext context)
    {
        /// <summary>
        /// Stores <paramref name="principal"/> on this gRPC call context.
        /// </summary>
        public void SetBrokerPrincipal(BrokerPrincipal principal)
        {
            ArgumentNullException.ThrowIfNull(context);
            ArgumentNullException.ThrowIfNull(principal);
            context.UserState[PrincipalUserStateKey] = principal;
        }

        /// <summary>
        /// Returns the authenticated <see cref="BrokerPrincipal"/> attached to this call context,
        /// or <see cref="BrokerPrincipal.Anonymous"/> when none was recorded.
        /// </summary>
        public BrokerPrincipal GetBrokerPrincipal()
        {
            ArgumentNullException.ThrowIfNull(context);
            return context.UserState.TryGetValue(PrincipalUserStateKey, out object? value)
                && value is BrokerPrincipal principal
                ? principal
                : BrokerPrincipal.Anonymous;
        }
    }
}
