using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Validates declarative <c>DeadLetterEndpoint</c> routing across transport options and topology models,
/// enforcing identifier allowlists, <c>Endpoints</c>/<c>EndpointRoutes</c> conflict checks, target existence,
/// self-loop rejection, and multi-hop cycle detection via 3-color DFS.
/// </summary>
internal static class DeadLetterRoutingValidator
{
    private const string ServicesPathSegment = "/services/";

    private enum VisitState
    {
        Visiting = 1,
        Visited = 2,
    }

    /// <summary>
    /// Extracts a logical endpoint slug from either a plain endpoint slug or a full Service Broker service URI
    /// (<c>//prefix/services/{slug}</c>).
    /// </summary>
    internal static string ExtractRouteEndpointSlug(string key)
    {
        if (string.IsNullOrWhiteSpace(key))
        {
            return string.Empty;
        }

        string trimmed = key.Trim();
        int servicesMarker = trimmed.LastIndexOf(ServicesPathSegment, StringComparison.OrdinalIgnoreCase);
        if (servicesMarker >= 0)
        {
            string candidate = trimmed[(servicesMarker + ServicesPathSegment.Length)..];
            if (!string.IsNullOrWhiteSpace(candidate))
            {
                return candidate;
            }
        }

        return trimmed;
    }

    /// <summary>
    /// Validates <c>DeadLetterEndpoint</c> configuration across <see cref="SqlServerTransportOptions.Endpoints"/>
    /// and <see cref="SqlServerTransportOptions.EndpointRoutes"/>.
    /// </summary>
    public static ValidateOptionsResult ValidateTransportOptions(SqlServerTransportOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        var configuredEndpoints = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var endpointDlqTargets = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        var routingGraph = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        foreach (EndpointTopologyDefinition endpoint in options.Endpoints)
        {
            if (endpoint is null)
            {
                continue;
            }

            if (!string.IsNullOrWhiteSpace(endpoint.EndpointName))
            {
                configuredEndpoints.Add(endpoint.EndpointName);
            }

            if (string.IsNullOrWhiteSpace(endpoint.DeadLetterEndpoint))
            {
                continue;
            }

            if (!TryValidateTarget(endpoint.DeadLetterEndpoint, $"endpoint '{endpoint.EndpointName}'", out string validTarget, out string? targetError))
            {
                return ValidateOptionsResult.Fail(targetError!);
            }

            if (string.IsNullOrWhiteSpace(endpoint.EndpointName))
            {
                continue;
            }

            if (endpointDlqTargets.TryGetValue(endpoint.EndpointName, out string? existingTarget)
                && !string.Equals(existingTarget, validTarget, StringComparison.OrdinalIgnoreCase))
            {
                return ValidateOptionsResult.Fail(
                    $"Conflicting DeadLetterEndpoint configuration for endpoint '{endpoint.EndpointName}': '{existingTarget}' vs '{validTarget}'.");
            }

            endpointDlqTargets[endpoint.EndpointName] = validTarget;
            routingGraph[endpoint.EndpointName] = validTarget;
        }

        foreach (KeyValuePair<string, EndpointRoutingOptions> pair in options.EndpointRoutes)
        {
            EndpointRoutingOptions? route = pair.Value;
            if (route is null || string.IsNullOrWhiteSpace(route.DeadLetterEndpoint))
            {
                continue;
            }

            string sourceSlug = ExtractRouteEndpointSlug(pair.Key);
            if (string.IsNullOrWhiteSpace(sourceSlug))
            {
                return ValidateOptionsResult.Fail(
                    $"EndpointRoutes key '{pair.Key}' cannot be empty when DeadLetterEndpoint is configured.");
            }

            if (!TryValidateTarget(route.DeadLetterEndpoint, $"route '{pair.Key}'", out string validTarget, out string? targetError))
            {
                return ValidateOptionsResult.Fail(targetError!);
            }

            if (endpointDlqTargets.TryGetValue(sourceSlug, out string? endpointTarget)
                && !string.Equals(endpointTarget, validTarget, StringComparison.OrdinalIgnoreCase))
            {
                return ValidateOptionsResult.Fail(
                    $"Conflicting DeadLetterEndpoint configuration for endpoint '{sourceSlug}': Endpoints specifies '{endpointTarget}', while EndpointRoutes specifies '{validTarget}'.");
            }

            if (routingGraph.TryGetValue(sourceSlug, out string? existingRouteTarget)
                && !string.Equals(existingRouteTarget, validTarget, StringComparison.OrdinalIgnoreCase))
            {
                return ValidateOptionsResult.Fail(
                    $"Conflicting DeadLetterEndpoint configuration for endpoint '{sourceSlug}' in EndpointRoutes: '{existingRouteTarget}' vs '{validTarget}'.");
            }

            routingGraph[sourceSlug] = validTarget;
        }

        string? error = ValidateGraph(routingGraph, configuredEndpoints);
        return error is null
            ? ValidateOptionsResult.Success
            : ValidateOptionsResult.Fail(error);
    }

    /// <summary>
    /// Validates <c>DeadLetterEndpoint</c> definitions for a complete set of topology endpoints.
    /// </summary>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when a target slug is invalid, missing, or forms a cycle.</exception>
    public static void ValidateTopologyEndpoints(IReadOnlyList<EndpointTopologyDefinition> endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);

        var configuredEndpoints = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var routingGraph = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        foreach (EndpointTopologyDefinition endpoint in endpoints)
        {
            ArgumentNullException.ThrowIfNull(endpoint);
            configuredEndpoints.Add(endpoint.EndpointName);

            if (string.IsNullOrWhiteSpace(endpoint.DeadLetterEndpoint))
            {
                continue;
            }

            string validTarget = SqlIdentifierValidator.ValidateEndpointName(endpoint.DeadLetterEndpoint);
            routingGraph[endpoint.EndpointName] = validTarget;
        }

        string? error = ValidateGraph(routingGraph, configuredEndpoints);
        if (error is not null)
        {
            throw new ServiceBrokerConfigurationException(error);
        }
    }

    private static string? ValidateGraph(
        Dictionary<string, string> routingGraph,
        HashSet<string> configuredEndpoints)
    {
        if (routingGraph.Count == 0)
        {
            return null;
        }

        string[] orderedSources = routingGraph.Keys
            .OrderBy(static k => k, StringComparer.OrdinalIgnoreCase)
            .ToArray();

        foreach (string source in orderedSources)
        {
            string target = routingGraph[source];
            if (!configuredEndpoints.Contains(target))
            {
                return $"Endpoint '{source}' configures DeadLetterEndpoint '{target}', which is not declared in configured Endpoints.";
            }
        }

        var visitStates = new Dictionary<string, VisitState>(StringComparer.OrdinalIgnoreCase);
        var path = new List<string>();
        var pathIndex = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);

        foreach (string source in orderedSources)
        {
            if (visitStates.ContainsKey(source))
            {
                continue;
            }

            string? cycleError = DetectCycle(source, routingGraph, visitStates, path, pathIndex);
            if (cycleError is not null)
            {
                return cycleError;
            }
        }

        return null;
    }

    private static bool TryValidateTarget(
        string candidate,
        string contextLabel,
        out string validTarget,
        out string? error)
    {
        try
        {
            validTarget = SqlIdentifierValidator.ValidateEndpointName(candidate);
            error = null;
            return true;
        }
        catch (ServiceBrokerConfigurationException ex)
        {
            validTarget = string.Empty;
            error = $"Invalid DeadLetterEndpoint for {contextLabel}: {ex.Message}";
            return false;
        }
    }

    private static string? DetectCycle(
        string node,
        Dictionary<string, string> routingGraph,
        Dictionary<string, VisitState> visitStates,
        List<string> path,
        Dictionary<string, int> pathIndex)
    {
        visitStates[node] = VisitState.Visiting;
        pathIndex[node] = path.Count;
        path.Add(node);

        if (routingGraph.TryGetValue(node, out string? next))
        {
            if (string.Equals(node, next, StringComparison.OrdinalIgnoreCase))
            {
                return $"DeadLetterEndpoint cycle detected: endpoint '{node}' cannot route dead-letters to itself ({node} -> {next}).";
            }

            if (!visitStates.TryGetValue(next, out VisitState nextState))
            {
                string? nestedError = DetectCycle(next, routingGraph, visitStates, path, pathIndex);
                if (nestedError is not null)
                {
                    return nestedError;
                }
            }
            else if (nextState == VisitState.Visiting)
            {
                int cycleStart = pathIndex[next];
                var cycleNodes = new List<string>(path.Count - cycleStart + 1);
                for (int i = cycleStart; i < path.Count; i++)
                {
                    cycleNodes.Add(path[i]);
                }

                cycleNodes.Add(next);
                return $"DeadLetterEndpoint cycle detected: {string.Join(" -> ", cycleNodes)}.";
            }
        }

        path.RemoveAt(path.Count - 1);
        pathIndex.Remove(node);
        visitStates[node] = VisitState.Visited;
        return null;
    }
}
