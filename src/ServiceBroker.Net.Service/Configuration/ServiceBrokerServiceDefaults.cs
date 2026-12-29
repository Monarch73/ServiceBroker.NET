namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Centralized default configuration values, listener settings, and operational bounds for <c>ServiceBroker.Net.Service</c>.
/// </summary>
internal static class ServiceBrokerServiceDefaults
{
    public const int DefaultHttpPort = 5000;
    public const int DefaultGrpcPort = 5001;

    public const string ServiceBrokerSectionName = "ServiceBroker";
    public const string ConnectionStringName = "ServiceBroker";
    public const string HttpPortConfigKey = "ServiceBroker:HttpPort";
    public const string GrpcPortConfigKey = "ServiceBroker:GrpcPort";
    public const string ManagementSectionKey = "ServiceBroker:Management";
    public const string HealthCheckSectionKey = "ServiceBroker:HealthCheck";
    public const string SecuritySectionKey = "ServiceBroker:Security";
    public const string GrpcSecuritySectionKey = "ServiceBroker:Security:Grpc";
    public const string ManagementSecuritySectionKey = "ServiceBroker:Security:Management";
    public const string AspNetCoreUrlsConfigKey = "ASPNETCORE_URLS";
    public const string UrlsConfigKey = "URLS";

    public const int Sha256HexLength = 64;
    public const string DefaultJwtRoleClaimType = "role";
    public const string DefaultJwtScopeClaimType = "scope";

    public const string DefaultManagementCookieName = ".ServiceBroker.Management";
    public const string DefaultOidcCallbackPath = "/api/v1/auth/signin-oidc";
    public const string DefaultOidcSignedOutCallbackPath = "/api/v1/auth/signout-callback-oidc";
    public const string DefaultForwardedUserHeaderName = "X-Forwarded-User";
    public const string DefaultForwardedRolesHeaderName = "X-Forwarded-Roles";
    public const int DefaultTrustForwardLimit = 1;
    public const int MaxTrustForwardLimit = 10;
    public const string ManagementCsrfHeaderName = "X-Requested-With";
    public const string ManagementCsrfHeaderValue = "ServiceBrokerWebUi";

    public const string DefaultSchemaName = "sb";
    public const string DefaultServicePrefix = "//servicebroker.net";
    public const string DefaultBrokerServiceName = "broker";
    internal const string UnknownMessageType = "unknown";

    public const int MinDialogPoolSize = 1;
    public const int DefaultDialogPoolSize = 16;
    public const int MaxDialogPoolSize = 256;

    public const int MinMulticastBatchSize = 1;
    public const int DefaultMaxMulticastBatchSize = 64;
    public const int MaxMulticastBatchSize = 256;

    public const int MinReceiveWaitTimeoutMs = 500;
    public const int MaxReceiveWaitTimeoutMs = 10_000;

    public const int DefaultMaxBatchPayloadBytes = 16 * 1024 * 1024;
    public const int GrpcFramingOverheadBytes = 256 * 1024;
    public const long DefaultMaxMessagesPerDialog = 10_000;
    public const int DefaultMaxTotalSqlReceiveWorkers = 64;
    public const int DefaultProvisioningLockTimeoutMs = 30_000;

    public const int DefaultSystemWorkerReceiveBatchSize = 10;
    public const int MaxReceiveBatchSize = 1_000;
    public const int MinPoisonRollbackThreshold = 1;
    public const int DefaultPoisonRollbackThreshold = 3;
    public const int MaxPoisonRollbackThreshold = 4;
    public const int DefaultMaxClientCreditsPerStream = 256;

    public const int DefaultDeadLetterPeekCount = 50;
    public const int MaxDeadLetterPeekCount = 500;
    public const int DefaultScheduledPeekCount = 50;
    public const int MaxScheduledPeekCount = 500;
    public const int DefaultRecurringPeekCount = 50;
    public const int MaxRecurringPeekCount = 500;
    public const int MaxDeadLetterReplayCount = 500;
    public const int MaxDeadLetterPurgeCount = 5_000;
    public const int MaxDeadLetterScanCount = 5_000;
    public const long DefaultMaxDeadLetterScanBytes = 64L * 1024 * 1024;
    public const int MaxDialogCleanupCount = 500;
    public const int MaxTransmissionQueueErrorsCount = 50;

    public const string TemporaryEndpointPrefix = "tmp-";
    public const int MinMaxTemporaryEndpoints = 1;
    public const int DefaultMaxTemporaryEndpoints = 256;
    public const int MaxAllowedTemporaryEndpoints = 4_096;
    public const int DefaultTemporaryEndpointTtlSeconds = 300;
    public const int MinTemporaryEndpointTtlSeconds = 1;
    public const int MaxTemporaryEndpointTtlSeconds = 86_400;

    public static readonly TimeSpan DefaultReceiveWaitTimeout = TimeSpan.FromSeconds(5);
    public static readonly TimeSpan DefaultDeliveryLeaseTimeout = TimeSpan.FromSeconds(30);
    public static readonly TimeSpan DefaultMaxDeliveryLeaseDuration = TimeSpan.FromMinutes(5);
    public static readonly TimeSpan DefaultShutdownTimeout = TimeSpan.FromSeconds(30);
    public static readonly TimeSpan DefaultSlowConsumerWarningThreshold = TimeSpan.FromSeconds(10);
    public static readonly TimeSpan DefaultMaxDialogAge = TimeSpan.FromHours(1);
    public static readonly TimeSpan DefaultSqlReconnectMinDelay = TimeSpan.FromMilliseconds(500);
    public static readonly TimeSpan DefaultSqlReconnectMaxDelay = TimeSpan.FromSeconds(30);
    public static readonly TimeSpan DefaultSqlStartupLoginRetryTimeout = TimeSpan.FromSeconds(60);
    public static readonly TimeSpan DefaultSubscriptionCacheTtl = TimeSpan.FromSeconds(30);
    public static readonly TimeSpan DefaultRequestTimeout = TimeSpan.FromSeconds(30);
    public static readonly TimeSpan DefaultTemporaryEndpointReaperInterval = TimeSpan.FromSeconds(30);
    public static readonly TimeSpan MinTemporaryEndpointReaperInterval = TimeSpan.FromSeconds(1);
    public static readonly TimeSpan DefaultMaxTemporaryEndpointTtl = TimeSpan.FromHours(1);
    public static readonly TimeSpan DefaultRecurringMisfireGracePeriod = TimeSpan.FromSeconds(60);
    public static readonly TimeSpan MinRecurringMisfireGracePeriod = TimeSpan.FromSeconds(1);
    public static readonly TimeSpan MaxRecurringMisfireGracePeriod = TimeSpan.FromHours(24);
    public static readonly TimeSpan DefaultManagementCookieExpiration = TimeSpan.FromHours(8);
    public static readonly IReadOnlyList<string> DefaultJwtPrincipalClaimTypes = ["client_id", "azp", "sub"];
    public static readonly IReadOnlyList<string> DefaultOidcScopes = ["openid", "profile"];
    public static readonly IReadOnlyList<string> DefaultOidcPrincipalClaimTypes = ["preferred_username", "email", "name", "sub"];
    public static readonly IReadOnlyList<string> DefaultForwardedRoleDelimiters = [",", ";", " "];
    public static readonly IReadOnlyList<string> DefaultViewerRoles = ["viewer"];
    public static readonly IReadOnlyList<string> DefaultOperatorRoles = ["operator"];
    public static readonly IReadOnlyList<string> DefaultAdminRoles = ["admin"];
    public static readonly IReadOnlyList<string> DefaultPayloadReaderRoles = ["payload-reader", "payloadreader"];
}
