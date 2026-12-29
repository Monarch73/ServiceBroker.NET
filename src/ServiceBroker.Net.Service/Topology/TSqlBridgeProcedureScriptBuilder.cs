using System.Globalization;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Topology;

/// <summary>
/// Builds the native T-SQL enqueue bridge DDL statements
/// (<c>fn_MatchRoutingKey</c>, <c>sp_Send</c>, and <c>sp_Publish</c>) using <see cref="ServiceBrokerHeaders"/> constants,
/// strict UTF-8 encoding, and pooled dialog reuse with zero dynamic SQL.
/// </summary>
internal static class TSqlBridgeProcedureScriptBuilder
{
    private const string EnvelopeVersion = MessageEnvelope.CurrentVersion;
    private const int MaxTargetEndpointLength = 64;
    private const int MaxMessageTypeLength = 256;
    private const int MaxHeaderKeyLength = RoutingKeyValidator.MaxHeaderFilterKeyLength;
    private const int MaxHeaderValueLength = SystemTextJsonMessageSerializer.DefaultMaxHeaderValueLength;
    private const int MaxTotalHeaders = SystemTextJsonMessageSerializer.DefaultMaxHeaderCount;
    private const string Utf8Collation = "Latin1_General_100_CI_AS_SC_UTF8";

    /// <summary>
    /// Builds the idempotent <c>CREATE OR ALTER FUNCTION</c> statement for <c>fn_MatchRoutingKey</c>, the T-SQL counterpart
    /// of <see cref="SubscriptionRouteMatcher.IsTopicMatch(string?, string?)"/>. On a mismatch only the most recent
    /// <c>#</c> is extended, which bounds the work to pattern segments times key segments.
    /// </summary>
    internal static string BuildMatchRoutingKeyFunctionSql(ITopologyModel model)
    {
        ArgumentNullException.ThrowIfNull(model);

        string function = SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.MatchRoutingKeyFunctionName);

        return $$"""
            CREATE OR ALTER FUNCTION {{function}} (@Pattern NVARCHAR(256), @RoutingKey NVARCHAR(256))
            RETURNS BIT
            WITH SCHEMABINDING
            AS
            BEGIN
                IF @Pattern IS NULL
                BEGIN
                    RETURN 1;
                END;

                -- A trailing dot terminates every segment; an absent routing key has no segments.
                DECLARE @p NVARCHAR(257) = @Pattern + N'.';
                DECLARE @k NVARCHAR(257) = CASE WHEN DATALENGTH(@RoutingKey) > 0 THEN @RoutingKey + N'.' ELSE N'' END;
                DECLARE @pEnd INT = DATALENGTH(@p) / 2;
                DECLARE @kEnd INT = DATALENGTH(@k) / 2;
                IF @kEnd - DATALENGTH(REPLACE(@k, N'.', N'')) / 2 > {{RoutingKeyValidator.MaxRoutingKeySegments}}
                BEGIN
                    RETURN 0;
                END;

                DECLARE @pPos INT = 1, @kPos INT = 1, @hashP INT = 0, @hashK INT = 0;
                DECLARE @pNext INT, @kNext INT, @segment NVARCHAR(256);
                WHILE @kPos <= @kEnd
                BEGIN
                    SET @pNext = CASE WHEN @pPos <= @pEnd THEN CHARINDEX(N'.', @p, @pPos) + 1 ELSE @pPos END;
                    SET @segment = CASE WHEN @pPos <= @pEnd THEN SUBSTRING(@p, @pPos, @pNext - @pPos - 1) END;
                    SET @kNext = CHARINDEX(N'.', @k, @kPos) + 1;

                    IF @segment = N'#'
                    BEGIN
                        SET @hashP = @pNext;
                        SET @hashK = @kPos;
                        SET @pPos = @pNext;
                    END
                    ELSE IF @segment = N'*'
                        OR @segment COLLATE Latin1_General_100_BIN2 = SUBSTRING(@k, @kPos, @kNext - @kPos - 1) COLLATE Latin1_General_100_BIN2
                    BEGIN
                        SET @pPos = @pNext;
                        SET @kPos = @kNext;
                    END
                    ELSE IF @hashP > 0
                    BEGIN
                        SET @hashK = CHARINDEX(N'.', @k, @hashK) + 1;
                        SET @pPos = @hashP;
                        SET @kPos = @hashK;
                    END
                    ELSE
                    BEGIN
                        RETURN 0;
                    END;
                END;

                -- The key is consumed, so only # segments may remain in the pattern.
                RETURN CASE WHEN DATALENGTH(REPLACE(SUBSTRING(@p, @pPos, @pEnd), N'#.', N'')) = 0 THEN 1 ELSE 0 END;
            END;
            """;
    }

    /// <summary>
    /// Builds the idempotent <c>CREATE OR ALTER PROCEDURE</c> statement for <c>sp_Send</c>.
    /// </summary>
    internal static string BuildSendStoredProcedureSql(ITopologyModel model)
    {
        ArgumentNullException.ThrowIfNull(model);

        string validPrefix = SqlIdentifierValidator.ValidateServicePrefix(model.ServicePrefix);
        string servicePrefixLiteral = TopologyScriptGenerator.EscapeSqlStringLiteral(validPrefix.TrimEnd('/'));
        string sendProc = SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.SendStoredProcedureName);
        ProcedureContext context = BuildContext(model);

        string commonValidation = BuildCommonTSqlValidationSql();
        string envelopeAndUtf8 = BuildEnvelopeBuildAndUtf8EncodeSql(
            model,
            ServiceBrokerHeaders.MessageKinds.Command,
            includeDestinationService: true);
        string slotHash = BuildTSqlDialogSlotHashSql();
        string acquireAndSend = BuildAcquirePooledDialogAndSendSql(context, "    ");

        return $$"""
            CREATE OR ALTER PROCEDURE {{sendProc}}
                @TargetEndpoint NVARCHAR(128),
                @MessageType NVARCHAR(256),
                @PayloadJson NVARCHAR(MAX),
                @MessageId UNIQUEIDENTIFIER = NULL OUTPUT,
                @CorrelationId UNIQUEIDENTIFIER = NULL,
                @PartitionKey NVARCHAR(256) = NULL,
                @HeadersJson NVARCHAR(MAX) = NULL,
                @TimeToLiveSeconds INT = NULL,
                @SourceEndpoint NVARCHAR(128) = N'{{ServiceBrokerHeaders.Sources.TSql}}',
                @RoutingKey NVARCHAR(256) = NULL,
                @CausationId UNIQUEIDENTIFIER = NULL,
                @ConversationId UNIQUEIDENTIFIER = NULL
            WITH EXECUTE AS OWNER
            AS
            BEGIN
                SET NOCOUNT ON;

                IF @TargetEndpoint IS NULL
                    OR LEN(@TargetEndpoint) = 0
                    OR LEN(@TargetEndpoint) > {{MaxTargetEndpointLength}}
                    OR DATALENGTH(@TargetEndpoint) <> LEN(@TargetEndpoint) * 2
                    OR @TargetEndpoint COLLATE Latin1_General_100_BIN2 NOT LIKE N'[a-z0-9]%'
                    OR @TargetEndpoint COLLATE Latin1_General_100_BIN2 LIKE N'%[^-a-z0-9_]%'
                BEGIN
                    THROW 51001, N'TargetEndpoint must match ^[a-z0-9][a-z0-9_-]{0,63}$.', 1;
                END;

                DECLARE @targetServiceUri NVARCHAR(256) = N'{{servicePrefixLiteral}}/services/' + @TargetEndpoint;
                IF NOT EXISTS (SELECT 1 FROM sys.services WHERE [name] = @targetServiceUri)
                BEGIN
                    THROW 51002, N'Target endpoint service does not exist in sys.services.', 1;
                END;

            {{commonValidation}}

            {{envelopeAndUtf8}}

            {{slotHash}}

                DECLARE @conversationHandle UNIQUEIDENTIFIER = NULL;
                DECLARE @startedTran BIT = 0;
                DECLARE @nowUtc DATETIME2(3);
                DECLARE @dialogExpiresAtUtc DATETIME2(3);

            {{acquireAndSend}}
            END;
            """;
    }

    /// <summary>
    /// Builds the idempotent <c>CREATE OR ALTER PROCEDURE</c> statement for <c>sp_Publish</c>.
    /// </summary>
    internal static string BuildPublishStoredProcedureSql(ITopologyModel model)
    {
        ArgumentNullException.ThrowIfNull(model);

        string publishProc = SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.PublishStoredProcedureName);
        string subscriptionsTable = SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.SubscriptionsTableName);
        string lockResourceLiteral = TopologyModel.FormatSubscriptionRegistrationLockResource(subscriptionsTable).Replace("'", "''", StringComparison.Ordinal);
        string matchFunction = SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.MatchRoutingKeyFunctionName);
        ProcedureContext context = BuildContext(model);

        string commonValidation = BuildCommonTSqlValidationSql();
        string envelopeAndUtf8 = BuildEnvelopeBuildAndUtf8EncodeSql(
            model,
            ServiceBrokerHeaders.MessageKinds.Event,
            includeDestinationService: false);
        string slotHash = BuildTSqlDialogSlotHashSql();
        string acquireAndSend = BuildAcquirePooledDialogAndSendSql(context, "        ");

        // Header keys are ASCII case-insensitive, values are exact, and of keys that differ only in case the last one counts,
        // exactly as in SubscriptionRouteMatcher. DATALENGTH is needed because "=" ignores trailing spaces.
        const string matchingHeader =
            "SELECT 1 FROM (SELECT TOP (1) h.[Value] FROM @headers AS h "
            + "WHERE h.[Key] = UPPER(f.[key] COLLATE Latin1_General_100_BIN2) AND DATALENGTH(h.[Key]) = DATALENGTH(f.[key]) "
            + "ORDER BY h.[Ordinal] DESC) AS m "
            + "WHERE m.[Value] = f.[value] COLLATE Latin1_General_100_BIN2 AND DATALENGTH(m.[Value]) = DATALENGTH(f.[value])";

        return $"""
            CREATE OR ALTER PROCEDURE {publishProc}
                @MessageType NVARCHAR(256),
                @PayloadJson NVARCHAR(MAX),
                @MessageId UNIQUEIDENTIFIER = NULL OUTPUT,
                @CorrelationId UNIQUEIDENTIFIER = NULL,
                @PartitionKey NVARCHAR(256) = NULL,
                @HeadersJson NVARCHAR(MAX) = NULL,
                @TimeToLiveSeconds INT = NULL,
                @SourceEndpoint NVARCHAR(128) = N'{ServiceBrokerHeaders.Sources.TSql}',
                @RoutingKey NVARCHAR(256) = NULL,
                @MatchedSubscribers INT = NULL OUTPUT,
                @CausationId UNIQUEIDENTIFIER = NULL,
                @ConversationId UNIQUEIDENTIFIER = NULL
            WITH EXECUTE AS OWNER
            AS
            BEGIN
                SET NOCOUNT ON;

                SET @MatchedSubscribers = 0;

            {commonValidation}

            {envelopeAndUtf8}

                -- Filter keys are ASCII, so other header keys can never match.
                DECLARE @headers TABLE (
                    [Ordinal] INT IDENTITY(1, 1) NOT NULL PRIMARY KEY CLUSTERED,
                    [Key] NVARCHAR(256) COLLATE Latin1_General_100_BIN2 NOT NULL,
                    [Value] NVARCHAR(MAX) COLLATE Latin1_General_100_BIN2 NULL
                );
                INSERT INTO @headers ([Key], [Value])
                SELECT UPPER([key] COLLATE Latin1_General_100_BIN2), [value]
                FROM OPENJSON(@mergedHeadersJson)
                WHERE [key] COLLATE Latin1_General_100_BIN2 NOT LIKE N'%[^ -~]%'
                OPTION (MAXDOP 1);

                DECLARE @subscribers TABLE (
                    [RowId] INT IDENTITY(1, 1) NOT NULL PRIMARY KEY CLUSTERED,
                    [SubscriberService] NVARCHAR(256) NOT NULL
                );

                DECLARE @subReadStartedTran BIT = 0;
                DECLARE @hadXactAbort BIT = CASE WHEN (@@OPTIONS & 16384) <> 0 THEN 1 ELSE 0 END;
                DECLARE @subLockAcquired BIT = 0;

                IF @@TRANCOUNT = 0
                BEGIN
                    SET XACT_ABORT ON;
                    BEGIN TRANSACTION;
                    SET @subReadStartedTran = 1;
                END;

                BEGIN TRY
                    DECLARE @subLockResult INT;
                    EXECUTE @subLockResult = sys.sp_getapplock
                        @Resource = N'{lockResourceLiteral}',
                        @LockMode = 'Shared',
                        @LockOwner = 'Transaction',
                        @LockTimeout = {TopologyModel.SubscriptionRegistrationLockTimeoutMs},
                        @DbPrincipal = 'public';

                    IF @subLockResult < 0
                    BEGIN
                        THROW 51013, N'Timed out acquiring shared subscription registration lock.', 1;
                    END;

                    SET @subLockAcquired = 1;

                    INSERT INTO @subscribers ([SubscriberService])
                    SELECT DISTINCT s.[SubscriberService]
                    FROM {subscriptionsTable} AS s
                    WHERE s.[MessageType] = @MessageType
                        AND EXISTS (SELECT 1 FROM sys.services AS svc WHERE svc.[name] = s.[SubscriberService] COLLATE Latin1_General_BIN)
                        AND (s.[RoutingKeyPattern] IS NULL OR {matchFunction}(s.[RoutingKeyPattern], @normalizedRoutingKey) = 1)
                        AND (s.[HeaderFiltersJson] IS NULL
                            OR (s.[MatchAllHeaders] = 1 AND NOT EXISTS (
                                SELECT 1
                                FROM OPENJSON(s.[HeaderFiltersJson]) AS f
                                WHERE NOT EXISTS ({matchingHeader})))
                            OR (s.[MatchAllHeaders] = 0 AND EXISTS (
                                SELECT 1
                                FROM OPENJSON(s.[HeaderFiltersJson]) AS f
                                WHERE EXISTS ({matchingHeader}))))
                    ORDER BY s.[SubscriberService] ASC;

                    SET @MatchedSubscribers = @@ROWCOUNT;

                    EXECUTE sys.sp_releaseapplock
                        @Resource = N'{lockResourceLiteral}',
                        @LockOwner = 'Transaction',
                        @DbPrincipal = 'public';
                    SET @subLockAcquired = 0;

                    IF @subReadStartedTran = 1
                    BEGIN
                        COMMIT TRANSACTION;
                        SET @subReadStartedTran = 0;
                        IF @hadXactAbort = 0
                        BEGIN
                            SET XACT_ABORT OFF;
                        END;
                    END;
                END TRY
                BEGIN CATCH
                    IF @subReadStartedTran = 1
                    BEGIN
                        IF XACT_STATE() <> 0
                        BEGIN
                            ROLLBACK TRANSACTION;
                        END;
                        SET @subReadStartedTran = 0;
                        IF @hadXactAbort = 0
                        BEGIN
                            SET XACT_ABORT OFF;
                        END;
                    END
                    ELSE IF @subLockAcquired = 1 AND XACT_STATE() = 1
                    BEGIN
                        EXECUTE sys.sp_releaseapplock
                            @Resource = N'{lockResourceLiteral}',
                            @LockOwner = 'Transaction',
                            @DbPrincipal = 'public';
                        SET @subLockAcquired = 0;
                    END;
                    THROW;
                END CATCH;

                IF @MatchedSubscribers = 0
                BEGIN
                    RETURN;
                END;

            {slotHash}

                DECLARE @idx INT = 1;
                DECLARE @subscriberCount INT = @MatchedSubscribers;
                DECLARE @deliveredSubscribers INT = 0;
                DECLARE @targetServiceUri NVARCHAR(256);
                DECLARE @conversationHandle UNIQUEIDENTIFIER;
                DECLARE @startedTran BIT;
                DECLARE @nowUtc DATETIME2(3);
                DECLARE @dialogExpiresAtUtc DATETIME2(3);

                WHILE @idx <= @subscriberCount
                BEGIN
                    SELECT @targetServiceUri = [SubscriberService]
                    FROM @subscribers
                    WHERE [RowId] = @idx;

                    IF NOT EXISTS (SELECT 1 FROM sys.services WHERE [name] = @targetServiceUri COLLATE Latin1_General_BIN)
                    BEGIN
                        SET @idx += 1;
                        CONTINUE;
                    END;

                    SET @conversationHandle = NULL;
                    SET @startedTran = 0;

            {acquireAndSend}

                    SET @deliveredSubscribers += 1;
                    SET @idx += 1;
                END;

                SET @MatchedSubscribers = @deliveredSubscribers;
            END;
            """;
    }

    private static ProcedureContext BuildContext(ITopologyModel model) => new(
        SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.TSqlDialogPoolTableName),
        SqlIdentifierValidator.EscapeBracketIdentifier(model.TSqlInitiatorServiceUri),
        SqlIdentifierValidator.EscapeBracketIdentifier(model.MessagingContractUri),
        SqlIdentifierValidator.EscapeBracketIdentifier(model.EnvelopeMessageTypeUri));

    private static string BuildCommonTSqlValidationSql() => $"""
            DECLARE @secondColon INT = CASE WHEN @MessageType IS NULL THEN 0 ELSE CHARINDEX(N':', @MessageType, 5) END;
            IF @MessageType IS NULL
                OR LEN(@MessageType) = 0
                OR LEN(@MessageType) > {MaxMessageTypeLength}
                OR DATALENGTH(@MessageType) <> LEN(@MessageType) * 2
                OR CHARINDEX(N', version=', LOWER(@MessageType)) > 0
                OR CHARINDEX(N'`', @MessageType) > 0
                OR @MessageType COLLATE Latin1_General_100_BIN2 NOT LIKE N'urn:[a-z0-9]%:%'
                OR @MessageType COLLATE Latin1_General_100_BIN2 LIKE N'%[^-a-z0-9._:]%'
                OR @secondColon = 0
                OR (@secondColon - 5) > 32
                OR @secondColon >= LEN(@MessageType)
            BEGIN
                THROW 51003, N'MessageType must be a valid lowercase URN (max {MaxMessageTypeLength} chars) without CLR type markers.', 1;
            END;

            IF @PayloadJson IS NULL OR LEN(@PayloadJson) = 0 OR ISJSON(@PayloadJson) <> 1
            BEGIN
                THROW 51004, N'PayloadJson must be a valid JSON object or array.', 1;
            END;

            IF @HeadersJson IS NOT NULL AND ISJSON(@HeadersJson, OBJECT) <> 1
            BEGIN
                THROW 51005, N'HeadersJson must be a valid JSON object.', 1;
            END;

            DECLARE @callerHeaderCount INT = 0;
            IF @HeadersJson IS NOT NULL
            BEGIN
                SELECT @callerHeaderCount = COUNT(*)
                FROM OPENJSON(@HeadersJson);

                IF EXISTS (
                    SELECT 1
                    FROM OPENJSON(@HeadersJson)
                    WHERE [type] <> 1
                        OR [key] IS NULL
                        OR LEN([key]) = 0
                        OR LEN(LTRIM(RTRIM([key]))) = 0
                        OR DATALENGTH([key]) / 2 > {MaxHeaderKeyLength}
                        OR DATALENGTH([value]) / 2 > {MaxHeaderValueLength}
                )
                BEGIN
                    THROW 51006, N'HeadersJson entries must have non-blank keys (<= {MaxHeaderKeyLength} chars) and string values (<= {MaxHeaderValueLength} chars).', 1;
                END;

                IF EXISTS (
                    SELECT 1
                    FROM OPENJSON(@HeadersJson)
                    WHERE LEFT(LOWER([key]), {ServiceBrokerHeaders.ReservedPrefix.Length}) = N'{ServiceBrokerHeaders.ReservedPrefix}'
                )
                BEGIN
                    THROW 51007, N'HeadersJson must not contain reserved {ServiceBrokerHeaders.ReservedPrefix}* header keys.', 1;
                END;
            END;

            DECLARE @normalizedRoutingKey NVARCHAR(256) = CASE WHEN DATALENGTH(@RoutingKey) > 0 THEN @RoutingKey END;
            IF @normalizedRoutingKey IS NOT NULL
                AND (DATALENGTH(@normalizedRoutingKey) / 2 > {RoutingKeyValidator.MaxRoutingKeyLength}
                    OR DATALENGTH(@normalizedRoutingKey) <> LEN(@normalizedRoutingKey) * 2
                    OR @normalizedRoutingKey COLLATE Latin1_General_100_BIN2 LIKE N'%[^-a-zA-Z0-9_.]%'
                    OR LEFT(@normalizedRoutingKey, 1) = N'.'
                    OR RIGHT(@normalizedRoutingKey, 1) = N'.'
                    OR CHARINDEX(N'..', @normalizedRoutingKey) > 0
                    OR LEN(@normalizedRoutingKey) - LEN(REPLACE(@normalizedRoutingKey, N'.', N'')) >= {RoutingKeyValidator.MaxRoutingKeySegments})
            BEGIN
                THROW 51012, N'RoutingKey must be dot-delimited non-empty segments of ASCII letters, digits, _ or - (max {RoutingKeyValidator.MaxRoutingKeyLength} chars, {RoutingKeyValidator.MaxRoutingKeySegments} segments).', 1;
            END;

            DECLARE @systemHeaderCount INT = 2
                + CASE WHEN @PartitionKey IS NOT NULL AND LEN(LTRIM(RTRIM(@PartitionKey))) > 0 THEN 1 ELSE 0 END
                + CASE WHEN @normalizedRoutingKey IS NOT NULL THEN 1 ELSE 0 END;

            IF (@callerHeaderCount + @systemHeaderCount) > {MaxTotalHeaders}
            BEGIN
                THROW 51008, N'Total message headers (caller + system) cannot exceed {MaxTotalHeaders}.', 1;
            END;

            IF @TimeToLiveSeconds IS NOT NULL AND @TimeToLiveSeconds <= 0
            BEGIN
                THROW 51009, N'TimeToLiveSeconds must be greater than zero when specified.', 1;
            END;

            IF @SourceEndpoint IS NULL OR LEN(LTRIM(RTRIM(@SourceEndpoint))) = 0
            BEGIN
                THROW 51010, N'SourceEndpoint must not be null or whitespace.', 1;
            END;
        """;

    private static string BuildEnvelopeBuildAndUtf8EncodeSql(
        ITopologyModel model,
        string messageKind,
        bool includeDestinationService)
    {
        string destinationLine = includeDestinationService
            ? "\n            'destinationService': @targetServiceUri,"
            : string.Empty;
        string maxMessageSizeBytes = model.MaxMessageSizeBytes.ToString(CultureInfo.InvariantCulture);

        return $$"""
            IF @MessageId IS NULL OR @MessageId = '00000000-0000-0000-0000-000000000000'
            BEGIN
                SET @MessageId = NEWID();
            END;

            DECLARE @effectiveCorrelationId UNIQUEIDENTIFIER = COALESCE(@CorrelationId, @MessageId);
            DECLARE @sentAtUtc DATETIME2(3) = SYSUTCDATETIME();
            DECLARE @expiresAtUtc DATETIME2(3) = CASE
                WHEN @TimeToLiveSeconds IS NOT NULL THEN DATEADD(SECOND, @TimeToLiveSeconds, @sentAtUtc)
                ELSE NULL
            END;
            DECLARE @sentAtIso NVARCHAR(34) = CONVERT(NVARCHAR(33), @sentAtUtc, 127) + N'Z';
            DECLARE @expiresAtIso NVARCHAR(34) = CASE
                WHEN @expiresAtUtc IS NOT NULL THEN CONVERT(NVARCHAR(33), @expiresAtUtc, 127) + N'Z'
                ELSE NULL
            END;

            DECLARE @schemaVersion INT = 1;
            DECLARE @reversedUrn NVARCHAR(256) = REVERSE(@MessageType);
            DECLARE @lastColonFromEnd INT = CHARINDEX(N':', @reversedUrn);
            IF @lastColonFromEnd > 2
            BEGIN
                DECLARE @lastSegment NVARCHAR(256) = RIGHT(@MessageType, @lastColonFromEnd - 1);
                IF @lastSegment COLLATE Latin1_General_100_BIN2 LIKE N'v[1-9]%'
                    AND SUBSTRING(@lastSegment, 2, 256) COLLATE Latin1_General_100_BIN2 NOT LIKE N'%[^0-9]%'
                BEGIN
                    DECLARE @parsedVersion INT = TRY_CAST(SUBSTRING(@lastSegment, 2, 256) AS INT);
                    IF @parsedVersion IS NOT NULL AND @parsedVersion >= 1
                    BEGIN
                        SET @schemaVersion = @parsedVersion;
                    END;
                END;
            END;

            DECLARE @mergedHeadersJson NVARCHAR(MAX) = COALESCE(@HeadersJson, N'{}');
            SET @mergedHeadersJson = JSON_MODIFY(@mergedHeadersJson, N'$."{{ServiceBrokerHeaders.Source}}"', N'{{ServiceBrokerHeaders.Sources.TSql}}');
            SET @mergedHeadersJson = JSON_MODIFY(@mergedHeadersJson, N'$."{{ServiceBrokerHeaders.MessageKind}}"', N'{{messageKind}}');
            IF @PartitionKey IS NOT NULL AND LEN(LTRIM(RTRIM(@PartitionKey))) > 0
            BEGIN
                SET @mergedHeadersJson = JSON_MODIFY(@mergedHeadersJson, N'$."{{ServiceBrokerHeaders.PartitionKey}}"', @PartitionKey);
            END;
            IF @normalizedRoutingKey IS NOT NULL
            BEGIN
                SET @mergedHeadersJson = JSON_MODIFY(@mergedHeadersJson, N'$."{{ServiceBrokerHeaders.RoutingKey}}"', @normalizedRoutingKey);
            END;

            DECLARE @envelopeJson NVARCHAR(MAX) = JSON_OBJECT(
                'envelopeVersion': N'{{EnvelopeVersion}}',
                'messageId': LOWER(CONVERT(NVARCHAR(36), @MessageId)),
                'messageType': @MessageType,
                'messageTypes': JSON_ARRAY(@MessageType),
                'schemaVersion': @schemaVersion,
                'correlationId': LOWER(CONVERT(NVARCHAR(36), @effectiveCorrelationId)),
                'causationId': LOWER(CONVERT(NVARCHAR(36), @CausationId)),
                'conversationId': LOWER(CONVERT(NVARCHAR(36), @ConversationId)),
                'sentAt': @sentAtIso,
                'expiresAt': @expiresAtIso,
                'sourceService': @SourceEndpoint,{{destinationLine}}
                'routingKey': @normalizedRoutingKey,
                'contentType': N'application/json; charset=utf-8',
                'headers': JSON_QUERY(@mergedHeadersJson),
                'payload': JSON_QUERY(@PayloadJson)
                ABSENT ON NULL
            );

            DECLARE @utf8Buffer TABLE (
                [Utf8Text] VARCHAR(MAX) COLLATE {{Utf8Collation}} NOT NULL
            );
            INSERT INTO @utf8Buffer ([Utf8Text]) VALUES (@envelopeJson);

            DECLARE @body VARBINARY(MAX);
            SELECT @body = CAST([Utf8Text] AS VARBINARY(MAX)) FROM @utf8Buffer;

            IF DATALENGTH(@body) > {{maxMessageSizeBytes}}
            BEGIN
                THROW 51011, N'Encoded UTF-8 MessageEnvelope exceeds configured MaxMessageSizeBytes ({{maxMessageSizeBytes}}).', 1;
            END;
        """;
    }

    private static string BuildTSqlDialogSlotHashSql() =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"""
                DECLARE @slotIndex INT = CASE
                    WHEN @PartitionKey IS NOT NULL AND LEN(LTRIM(RTRIM(@PartitionKey))) > 0
                        THEN CAST(CAST(SUBSTRING(HASHBYTES('SHA2_256', @PartitionKey), 1, 4) AS BIGINT) % {TopologyModel.DefaultTSqlDialogPoolSize} AS INT)
                    ELSE CAST(CAST(CAST(NEWID() AS VARBINARY(4)) AS BIGINT) % {TopologyModel.DefaultTSqlDialogPoolSize} AS INT)
                END;
            """);

    private static string BuildAcquirePooledDialogAndSendSql(
        ProcedureContext context,
        string indent)
    {
        string body = string.Create(
            CultureInfo.InvariantCulture,
            $$"""
            SELECT @conversationHandle = [ConversationHandle]
            FROM {{context.TSqlDialogPoolTable}}
            WHERE [TargetService] = @targetServiceUri
                AND [SlotIndex] = @slotIndex;

            IF @conversationHandle IS NULL
            BEGIN
                IF @@TRANCOUNT = 0
                BEGIN
                    BEGIN TRANSACTION;
                    SET @startedTran = 1;
                END;

                BEGIN TRY
                    SELECT @conversationHandle = [ConversationHandle]
                    FROM {{context.TSqlDialogPoolTable}} WITH (UPDLOCK, HOLDLOCK)
                    WHERE [TargetService] = @targetServiceUri
                        AND [SlotIndex] = @slotIndex;

                    IF @conversationHandle IS NULL
                    BEGIN
                        SET @nowUtc = SYSUTCDATETIME();
                        SET @dialogExpiresAtUtc = DATEADD(SECOND, {{TopologyModel.DefaultTSqlDialogLifetimeSeconds}}, @nowUtc);

                        BEGIN DIALOG CONVERSATION @conversationHandle
                            FROM SERVICE {{context.EscapedInitiatorService}}
                            TO SERVICE @targetServiceUri, 'CURRENT DATABASE'
                            ON CONTRACT {{context.EscapedMessagingContract}}
                            WITH ENCRYPTION = OFF;

                        INSERT INTO {{context.TSqlDialogPoolTable}} ([TargetService], [SlotIndex], [ConversationHandle], [CreatedAtUtc], [ExpiresAtUtc])
                        VALUES (@targetServiceUri, @slotIndex, @conversationHandle, @nowUtc, @dialogExpiresAtUtc);
                    END;

                    IF @startedTran = 1
                    BEGIN
                        COMMIT TRANSACTION;
                    END;
                END TRY
                BEGIN CATCH
                    IF @startedTran = 1 AND XACT_STATE() <> 0
                    BEGIN
                        ROLLBACK TRANSACTION;
                    END;
                    THROW;
                END CATCH;
            END;

            SEND ON CONVERSATION @conversationHandle
                MESSAGE TYPE {{context.EscapedEnvelopeMessageType}} (@body);
            """);

        return string.Join(
            '\n',
            body.Split('\n').Select(line => line.Length == 0 ? line : indent + line));
    }

    private sealed record ProcedureContext(
        string TSqlDialogPoolTable,
        string EscapedInitiatorService,
        string EscapedMessagingContract,
        string EscapedEnvelopeMessageType);
}
