namespace ServiceBroker.Net.Service.Infrastructure;

/// <summary>
/// Centralized, non-colliding <c>EventId</c> constants for all structured <c>[LoggerMessage]</c> declarations
/// in <c>ServiceBroker.Net.Service</c>.
/// </summary>
internal static class ServiceBrokerLogEventIds
{
    public const int BusStarted = 1001;
    public const int ClientStreamConnected = 1002;
    public const int ClientStreamDisconnected = 1003;
    public const int PoolUtilizationWarning = 1004;
    public const int UnsubscribedPublish = 1005;
    public const int ReplyEndpointReady = 1006;
    public const int ExpressEditionNotice = 1010;
    public const int PayloadLoggingEnabledWarning = 1011;
    public const int PayloadInspectionEnabledWarning = 1012;
    public const int AdministrativeDialogCleanupExecuted = 1013;
    public const int PublishRoutedToAlternate = 1014;
    public const int AlternateRoutingLoopPrevented = 1015;
    public const int FaultNotRoutedToAlternate = 1016;
    public const int CorruptSubscriptionRow = 1017;
    public const int FilteredBindingsReplacedByUnfiltered = 1018;
    public const int CorruptSubscriptionRowListingFallback = 1019;
    public const int DialogPoolCallerTransactionFallback = 1020;
    public const int SubscriptionRegistryCallerTransactionFallback = 1021;
    public const int QueuePoisonMessageHandlingMismatch = 1022;
    public const int QueuePoisonMessageHandlingAlterDeferred = 1023;
    public const int QueuePoisonMessageHandlingAltered = 1024;
    public const int QueuePoisonMessageHandlingAlterFailed = 1025;
    public const int BrokerStartupWaitingForSql = 1026;
    public const int BrokerStartupSqlReady = 1027;
    public const int BrokerStartupRetryAttempt = 1028;
    public const int GrpcSqlUnavailable = 1029;
    public const int PublishSubscriberEndpointNotFound = 1030;
    public const int CrossDatabasePooledDialogsPurged = 1031;
    public const int GrpcEndpointNotFound = 1032;

    public const int DelayedRedeliveryScheduled = 2002;
    public const int DeliveryLeaseExpired = 2003;
    public const int SlowConsumerDetected = 2004;
    public const int MessageScheduled = 2005;
    public const int ScheduledMessageCancelled = 2006;
    public const int ScheduledMessageCancelDialogCloseFailed = 2007;
    public const int RecurringScheduleUpserted = 2008;
    public const int RecurringScheduleFired = 2009;
    public const int RecurringScheduleMisfireSkipped = 2010;
    public const int RecurringSchedulePaused = 2011;
    public const int RecurringScheduleResumed = 2012;
    public const int RecurringScheduleTriggered = 2013;
    public const int RecurringScheduleDeleted = 2014;
    public const int RecurringScheduleDialogCloseFailed = 2015;
    public const int RecurringScheduleOrphanTimersReconciled = 2016;
    public const int ScheduledMessageDispatchFailed = 2017;
    public const int RecurringScheduleDispatchFailed = 2018;
    public const int ScheduledMessageDispatchDeferred = 2019;
    public const int DelayedRetryDispatchDeferred = 2020;
    public const int DelayedRetryTargetEndpointNotFound = 2021;

    public const int MessageDeadLettered = 3001;
    public const int ServiceBrokerDialogError = 3002;
    public const int MessageDeadLetteredToCustomEndpoint = 3003;
    public const int FaultEventPublished = 3004;
    public const int FaultPublishValidationRejected = 3005;
    public const int TemporaryEndpointDeadLetterSkipped = 3006;
    public const int DeadLetterCustomEndpointNotFoundFallback = 3007;

    public const int ReceiveWorkerTransientOutage = 4001;
    public const int ReceiveWorkerConnectivityRecovered = 4002;
    public const int DelayedRetryWorkerTransientOutage = 4003;
    public const int DelayedRetryWorkerConnectivityRecovered = 4004;
    public const int InitiatorBusCleanerTransientOutage = 4005;
    public const int InitiatorBusCleanerConnectivityRecovered = 4006;
    public const int ReplyWorkerTransientOutage = 4007;
    public const int ReplyWorkerConnectivityRecovered = 4008;
    public const int NewBrokerDetected = 4010;
    public const int ScheduledMessageWorkerTransientOutage = 4011;
    public const int ScheduledMessageWorkerConnectivityRecovered = 4012;
    public const int TSqlInitiatorCleanerTransientOutage = 4013;
    public const int TSqlInitiatorCleanerConnectivityRecovered = 4014;
    public const int TSqlDialogPoolRotated = 4015;
    public const int TSqlDialogOldHandleCloseFailed = 4016;
    public const int QueuePoisonReconcilerTransientOutage = 4017;
    public const int QueuePoisonReconcilerRecovered = 4018;

    public const int QueueDisabledDetected = 5001;
    public const int PoisonMessageQuarantined = 5002;

    public const int AnonymousGrpcAuthWarning = 6001;
    public const int InsecureGrpcCredentialsWarning = 6002;
    public const int GrpcAuthenticationSucceeded = 6003;
    public const int GrpcAuthenticationFailed = 6004;
    public const int GrpcAuthorizationDenied = 6005;
    public const int GrpcConsumeStreamTerminatedForAuthz = 6006;

    public const int AnonymousManagementAuthWarning = 6101;
    public const int InsecureManagementAuthWarning = 6102;
    public const int ManagementAuthenticationSucceeded = 6103;
    public const int ManagementAuthenticationFailed = 6104;
    public const int ManagementAuthorizationDenied = 6105;
    public const int ManagementAuditOperationExecuted = 6106;
    public const int ManagementCsrfRejected = 6107;
    public const int ManagementSessionSignedOut = 6108;

    public const int TemporaryEndpointRegistered = 7001;
    public const int TemporaryEndpointUnregistered = 7002;
    public const int TemporaryEndpointDropDeferred = 7003;
    public const int TemporaryEndpointOrphanReaped = 7004;
    public const int TemporaryEndpointReaperTransientOutage = 7005;
    public const int TemporaryEndpointReaperRecovered = 7006;
    public const int TemporaryEndpointOwnershipDenied = 7007;
    public const int TemporaryEndpointLimitReached = 7008;
    public const int TemporaryEndpointDdlRejected = 7009;
}
