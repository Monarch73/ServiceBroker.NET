using System.Text.RegularExpressions;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Configuration;

internal static partial class ClientConfigurationValidator
{
    internal const string EndpointNamePattern = "^[a-z0-9][a-z0-9\\-_]{0,63}$";

    [GeneratedRegex(EndpointNamePattern, RegexOptions.CultureInvariant)]
    private static partial Regex EndpointNameRegex();

    public static void ValidateEndpointName(string? endpointName)
    {
        if (string.IsNullOrWhiteSpace(endpointName) || !EndpointNameRegex().IsMatch(endpointName))
        {
            throw new ServiceBrokerConfigurationException(
                $"Invalid receive endpoint name '{endpointName}'. Endpoint names must match '{EndpointNamePattern}'.");
        }
    }

    public static void ValidateOptions(ServiceBrokerClientOptions options, bool hasCredentialsProvider = false)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (options.ServiceAddress is null)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.ServiceAddress is required.");
        }

        if (options.MaxMessageSizeBytes <= 0)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.MaxMessageSizeBytes must be greater than zero.");
        }

        if (options.MaxBatchPayloadBytes <= 0)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.MaxBatchPayloadBytes must be greater than zero.");
        }

        if (options.ShutdownTimeout <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.ShutdownTimeout must be greater than zero.");
        }

        if (options.DefaultRequestTimeout <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.DefaultRequestTimeout must be greater than zero.");
        }

        if (options.GrpcKeepAlivePingDelay <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.GrpcKeepAlivePingDelay must be greater than zero.");
        }

        if (options.GrpcKeepAlivePingTimeout <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.GrpcKeepAlivePingTimeout must be greater than zero.");
        }

        bool hasAnyCredentials = options.CredentialsProvider is not null || hasCredentialsProvider;
        if (hasAnyCredentials
            && options.ServiceAddress.IsAbsoluteUri
            && string.Equals(options.ServiceAddress.Scheme, Uri.UriSchemeHttp, StringComparison.OrdinalIgnoreCase)
            && !options.AllowInsecureCredentials)
        {
            throw new ServiceBrokerConfigurationException(
                "Client credentials cannot be sent over an insecure 'http://' ServiceAddress unless ServiceBrokerClientOptions.AllowInsecureCredentials is explicitly set to true.");
        }

        if (options.ClientCertificate is not null)
        {
            if (!options.ServiceAddress.IsAbsoluteUri
                || !string.Equals(options.ServiceAddress.Scheme, Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase))
            {
                throw new ServiceBrokerConfigurationException(
                    "ServiceBrokerClientOptions.ClientCertificate requires an 'https://' ServiceAddress.");
            }

            if (!options.ClientCertificate.HasPrivateKey)
            {
                throw new ServiceBrokerConfigurationException(
                    "ServiceBrokerClientOptions.ClientCertificate must include a private key.");
            }
        }
    }

    public static void ValidateEndpoint(ReceiveEndpointConfigurator endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);

        if (endpoint.ConcurrencyLimit < 1)
        {
            throw new ServiceBrokerConfigurationException(
                $"Endpoint '{endpoint.EndpointName}' ConcurrencyLimit must be >= 1.");
        }

        if (endpoint.ReceiveBatchSize < 1 || endpoint.ReceiveBatchSize > ServiceBrokerClientDefaults.MaxReceiveBatchSize)
        {
            throw new ServiceBrokerConfigurationException(
                $"Endpoint '{endpoint.EndpointName}' ReceiveBatchSize must be between 1 and {ServiceBrokerClientDefaults.MaxReceiveBatchSize}.");
        }

        if (endpoint.PoisonRollbackThreshold < 1 || endpoint.PoisonRollbackThreshold >= ServiceBrokerClientDefaults.SqlServerPoisonRollbackLimit)
        {
            throw new ServiceBrokerConfigurationException(
                $"Endpoint '{endpoint.EndpointName}' PoisonRollbackThreshold must be between 1 and {ServiceBrokerClientDefaults.MaxPoisonRollbackThreshold} (strictly below SQL Server's {ServiceBrokerClientDefaults.SqlServerPoisonRollbackLimit}-rollback queue shutdown threshold).");
        }

        if (endpoint.ReceiveWaitTimeout <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException(
                $"Endpoint '{endpoint.EndpointName}' ReceiveWaitTimeout must be greater than zero.");
        }

        if (endpoint.IsTemporary
            && (endpoint.TtlAfterDisconnect < ServiceBrokerClientDefaults.MinTemporaryEndpointTtl
                || endpoint.TtlAfterDisconnect > ServiceBrokerClientDefaults.MaxTemporaryEndpointTtl))
        {
            throw new ServiceBrokerConfigurationException(
                $"Temporary endpoint '{endpoint.EndpointName}' TtlAfterDisconnect must be between " +
                $"{ServiceBrokerClientDefaults.MinTemporaryEndpointTtl} and {ServiceBrokerClientDefaults.MaxTemporaryEndpointTtl}.");
        }
    }

    public static List<Type> GetConsumedMessageTypes(Type consumerType)
    {
        ArgumentNullException.ThrowIfNull(consumerType);
        return consumerType.GetInterfaces()
            .Where(static i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IConsumer<>))
            .Select(static i => i.GetGenericArguments()[0])
            .ToList();
    }

    public static List<Type> ValidateAndGetConsumedMessageTypes(Type consumerType)
    {
        ArgumentNullException.ThrowIfNull(consumerType);
        List<Type> consumedTypes = GetConsumedMessageTypes(consumerType);
        if (consumerType.IsAbstract || consumerType.IsInterface || consumerType.IsGenericTypeDefinition || consumedTypes.Count == 0)
        {
            throw new ServiceBrokerConfigurationException(
                $"Type '{consumerType.FullName}' must be a concrete non-open-generic class implementing at least one IConsumer<TMessage> interface.");
        }

        for (int i = 0; i < consumedTypes.Count; i++)
        {
            Type consumedType = consumedTypes[i];
            if (DefaultMessageTypeNameFormatter.IsClosedGenericBatchType(consumedType)
                && DefaultMessageTypeNameFormatter.IsClosedGenericBatchType(consumedType.GetGenericArguments()[0]))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Consumer '{consumerType.FullName}' cannot consume nested batch type '{consumedType.FullName}'. Batch<Batch<TMessage>> is not supported.");
            }
        }

        return consumedTypes;
    }

    public static void ValidateBatchOptions(
        string endpointName,
        Type consumerType,
        Type messageType,
        BatchOptions options)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(consumerType);
        ArgumentNullException.ThrowIfNull(messageType);
        ArgumentNullException.ThrowIfNull(options);

        if (options.MessageLimit < 1 || options.MessageLimit > ServiceBrokerClientDefaults.MaxBatchMessageLimit)
        {
            throw new ServiceBrokerConfigurationException(
                $"Endpoint '{endpointName}' batch consumer '{consumerType.Name}' for '{messageType.Name}' " +
                $"MessageLimit ({options.MessageLimit}) must be between 1 and {ServiceBrokerClientDefaults.MaxBatchMessageLimit}.");
        }

        if (options.TimeLimit <= TimeSpan.Zero || options.TimeLimit > ServiceBrokerClientDefaults.MaxBatchTimeLimit)
        {
            throw new ServiceBrokerConfigurationException(
                $"Endpoint '{endpointName}' batch consumer '{consumerType.Name}' for '{messageType.Name}' " +
                $"TimeLimit ({options.TimeLimit}) must be greater than zero and at most {ServiceBrokerClientDefaults.MaxBatchTimeLimit}.");
        }

        if (options.ConcurrencyLimit < 1 || options.ConcurrencyLimit > ServiceBrokerClientDefaults.MaxBatchConcurrencyLimit)
        {
            throw new ServiceBrokerConfigurationException(
                $"Endpoint '{endpointName}' batch consumer '{consumerType.Name}' for '{messageType.Name}' " +
                $"ConcurrencyLimit ({options.ConcurrencyLimit}) must be between 1 and {ServiceBrokerClientDefaults.MaxBatchConcurrencyLimit}.");
        }
    }

    public static void ValidateCompiledBatchBindings(ClientEndpointRegistration endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);

        if (!endpoint.HasBatchConsumers)
        {
            return;
        }

        var bindingsByUrn = new Dictionary<string, (bool HasSingle, List<Type> BatchConsumers)>(StringComparer.Ordinal);
        var singleBindings = new List<ConsumerMessageBinding>();
        var batchBindings = new List<ConsumerMessageBinding>();

        for (int i = 0; i < endpoint.ConsumerBindings.Count; i++)
        {
            ConsumerMessageBinding binding = endpoint.ConsumerBindings[i];
            if (binding.IsBatch && binding.BatchOptions is { } batchOptions)
            {
                ValidateBatchOptions(endpoint.EndpointName, binding.ConsumerType, binding.MessageType, batchOptions);
                batchBindings.Add(binding);
            }
            else if (!binding.IsBatch)
            {
                singleBindings.Add(binding);
            }

            if (!bindingsByUrn.TryGetValue(binding.MessageTypeUrn, out (bool HasSingle, List<Type> BatchConsumers) entry))
            {
                entry = (false, []);
            }

            if (binding.IsBatch)
            {
                if (!entry.BatchConsumers.Contains(binding.ConsumerType))
                {
                    entry.BatchConsumers.Add(binding.ConsumerType);
                }
            }
            else
            {
                entry.HasSingle = true;
            }

            bindingsByUrn[binding.MessageTypeUrn] = entry;
        }

        long effectiveCredits = endpoint.ComputeRawEffectiveInitialCredits();
        if (effectiveCredits > ServiceBrokerClientDefaults.MaxBatchTotalCredits)
        {
            throw new ServiceBrokerConfigurationException(
                $"Endpoint '{endpoint.EndpointName}' EffectiveInitialCredits ({effectiveCredits}) exceeds the maximum allowed " +
                $"limit of {ServiceBrokerClientDefaults.MaxBatchTotalCredits} for endpoints hosting batch consumers.");
        }

        foreach (KeyValuePair<string, (bool HasSingle, List<Type> BatchConsumers)> kvp in bindingsByUrn)
        {
            if (kvp.Value.BatchConsumers.Count == 0)
            {
                continue;
            }

            if (kvp.Value.HasSingle)
            {
                throw new ServiceBrokerConfigurationException(
                    $"Endpoint '{endpoint.EndpointName}' cannot mix single IConsumer<T> and batch IConsumer<Batch<T>> bindings " +
                    $"for the same message type URN '{kvp.Key}'.");
            }

            if (kvp.Value.BatchConsumers.Count > 1)
            {
                throw new ServiceBrokerConfigurationException(
                    $"Endpoint '{endpoint.EndpointName}' cannot bind multiple batch consumer types " +
                    $"({string.Join(", ", kvp.Value.BatchConsumers.Select(static t => t.Name))}) " +
                    $"to the same message type URN '{kvp.Key}'.");
            }
        }

        for (int i = 0; i < batchBindings.Count; i++)
        {
            ConsumerMessageBinding batchBinding = batchBindings[i];
            for (int j = 0; j < singleBindings.Count; j++)
            {
                ConsumerMessageBinding singleBinding = singleBindings[j];
                if (singleBinding.MessageType.IsAssignableFrom(batchBinding.MessageType)
                    || batchBinding.MessageType.IsAssignableFrom(singleBinding.MessageType))
                {
                    throw new ServiceBrokerConfigurationException(
                        $"Endpoint '{endpoint.EndpointName}' cannot mix single consumer '{singleBinding.ConsumerType.Name}' " +
                        $"for '{singleBinding.MessageType.Name}' and batch consumer '{batchBinding.ConsumerType.Name}' " +
                        $"for '{batchBinding.MessageType.Name}' because their message types overlap polymorphically.");
                }
            }
        }
    }

    public static (string ScheduleKey, string CronExpression, string TimeZoneId, Dictionary<string, string> Headers, string? RoutingKey)
        ValidateRecurringSchedule(
            string scheduleKey,
            bool isPublish,
            string? endpointName,
            string cronExpression,
            RecurringScheduleOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        string validKey = RecurringScheduleKeyValidator.Validate(scheduleKey);
        if (!isPublish)
        {
            ValidateEndpointName(endpointName);
        }

        if (string.IsNullOrWhiteSpace(cronExpression))
        {
            throw new ServiceBrokerConfigurationException("CRON expression cannot be null, empty, or whitespace.");
        }

        CronExpression parsedCron;
        try
        {
            parsedCron = CronExpression.Parse(cronExpression);
        }
        catch (FormatException ex)
        {
            throw new ServiceBrokerConfigurationException($"Invalid CRON expression '{cronExpression}': {ex.Message}", ex);
        }

        string timeZoneId = string.IsNullOrWhiteSpace(options.TimeZoneId)
            ? RecurringScheduleOptions.DefaultTimeZoneId
            : options.TimeZoneId.Trim();
        _ = CronExpression.ResolveTimeZone(timeZoneId);

        if (!Enum.IsDefined(options.MisfirePolicy))
        {
            throw new ServiceBrokerConfigurationException(
                $"Unsupported RecurringMisfirePolicy value '{options.MisfirePolicy}'.");
        }

        if (options.TimeToLive is { } ttl && ttl <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException(
                "RecurringScheduleOptions.TimeToLive must be greater than zero when specified.");
        }

        var copiedHeaders = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (KeyValuePair<string, string> entry in options.Headers)
        {
            if (string.IsNullOrWhiteSpace(entry.Key))
            {
                throw new ServiceBrokerConfigurationException("Message header keys must be non-empty.");
            }

            if (entry.Key.StartsWith(ServiceBrokerHeaders.ReservedPrefix, StringComparison.OrdinalIgnoreCase))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Header '{entry.Key}' uses the reserved '{ServiceBrokerHeaders.ReservedPrefix}' prefix and cannot be set by user code (SPEC-05 Section 4).");
            }

            copiedHeaders[entry.Key] = entry.Value;
        }

        string? routingKey = RoutingKeyValidator.ValidateOptionalRoutingKey(options.RoutingKey);

        return (validKey, parsedCron.RawExpression, timeZoneId, copiedHeaders, routingKey);
    }
}
