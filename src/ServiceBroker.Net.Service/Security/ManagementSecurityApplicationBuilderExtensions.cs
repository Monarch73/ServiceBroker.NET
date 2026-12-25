using System.Net;
using Microsoft.AspNetCore.HttpOverrides;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// ASP.NET Core middleware registration for Management API security, including raw TCP peer IP capture
/// prior to <c>UseForwardedHeaders</c> (using <c>.NET 10</c> <see cref="ForwardedHeadersOptions.KnownIPNetworks"/>).
/// </summary>
internal static class ManagementSecurityApplicationBuilderExtensions
{
    /// <summary>
    /// Adds Management security middleware (raw peer capture + fail-closed forwarded headers when configured,
    /// followed by authentication and authorization middleware).
    /// </summary>
    public static IApplicationBuilder UseServiceBrokerManagementSecurity(this IApplicationBuilder app)
    {
        ArgumentNullException.ThrowIfNull(app);

        BrokerSecurityOptions security = app.ApplicationServices
            .GetService<IOptions<BrokerSecurityOptions>>()?.Value ?? new BrokerSecurityOptions();

        if (security.Management.Mode == ManagementAuthMode.ForwardedHeaders
            && security.Management.ForwardedHeaders is { } forwarded)
        {
            app.Use(static (context, next) =>
            {
                context.Items[ManagementForwardedHeadersAuthenticationHandler.RawRemoteIpItemKey] =
                    context.Connection.RemoteIpAddress;
                return next(context);
            });

            var forwardedOptions = new ForwardedHeadersOptions
            {
                ForwardedHeaders = ForwardedHeaders.XForwardedFor | ForwardedHeaders.XForwardedProto,
                ForwardLimit = forwarded.TrustForwardLimit,
            };
            forwardedOptions.KnownProxies.Clear();
            forwardedOptions.KnownIPNetworks.Clear();

            foreach (string proxy in forwarded.TrustedProxies)
            {
                if (IPAddress.TryParse(proxy, out IPAddress? parsed))
                {
                    forwardedOptions.KnownProxies.Add(parsed);
                }
            }

            foreach (string network in forwarded.TrustedNetworks)
            {
                if (System.Net.IPNetwork.TryParse(network, out System.Net.IPNetwork parsed) && parsed.PrefixLength > 0)
                {
                    forwardedOptions.KnownIPNetworks.Add(parsed);
                }
            }

            app.UseForwardedHeaders(forwardedOptions);
        }

        app.UseAuthentication();
        app.UseAuthorization();
        return app;
    }
}
