using System.Globalization;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Topology;

/// <summary>
/// Builds the native T-SQL enqueue bridge stored procedure DDL statements
/// (<c>sp_Send</c> and <c>sp_Publish</c>) using <see cref="ServiceBrokerHeaders"/> constants,
/// strict UTF-8 encoding, and pooled dialog reuse with zero dynamic SQL.
/// </summary>
internal static class TSqlBridgeProcedureScriptBuilder
{
    private const string EnvelopeVersion = MessageEnvelope.CurrentVersion;
    private const int MaxTargetEndpointLength = 64;
    private const int MaxMessageTypeLength = 256;
    private const int MaxHeaderKeyLength = 256;
    private const int MaxHeaderValueLength = 4096;
    private const int MaxTotalHeaders = 64;
    private const string Utf8Collation = "Latin1_General_100_CI_AS_SC_UTF8";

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
        ProcedureContext context = BuildContext(model);

        string commonValidation = BuildCommonTSqlValidationSql();
        string envelopeAndUtf8 = BuildEnvelopeBuildAndUtf8EncodeSql(
            model,
            ServiceBrokerHeaders.MessageKinds.Event,
            includeDestinationService: false);
        string slotHash = BuildTSqlDialogSlotHashSql();
        string acquireAndSend = BuildAcquirePooledDialogAndSendSql(context, "        ");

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

                DECLARE @subscribers TABLE (
                    [RowId] INT IDENTITY(1, 1) NOT NULL PRIMARY KEY CLUSTERED,
                    [SubscriberService] NVARCHAR(256) NOT NULL
                );

                INSERT INTO @subscribers ([SubscriberService])
                SELECT DISTINCT [SubscriberService]
                FROM {subscriptionsTable}
                WHERE [MessageType] = @MessageType
                ORDER BY [SubscriberService] ASC;

                SET @MatchedSubscribers = @@ROWCOUNT;
                IF @MatchedSubscribers = 0
                BEGIN
                    RETURN;
                END;

            {slotHash}

                DECLARE @idx INT = 1;
                DECLARE @targetServiceUri NVARCHAR(256);
                DECLARE @conversationHandle UNIQUEIDENTIFIER;
                DECLARE @startedTran BIT;
                DECLARE @nowUtc DATETIME2(3);
                DECLARE @dialogExpiresAtUtc DATETIME2(3);

                WHILE @idx <= @MatchedSubscribers
                BEGIN
                    SELECT @targetServiceUri = [SubscriberService]
                    FROM @subscribers
                    WHERE [RowId] = @idx;

                    SET @conversationHandle = NULL;
                    SET @startedTran = 0;

            {acquireAndSend}

                    SET @idx += 1;
                END;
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

            DECLARE @systemHeaderCount INT = 2
                + CASE WHEN @PartitionKey IS NOT NULL AND LEN(LTRIM(RTRIM(@PartitionKey))) > 0 THEN 1 ELSE 0 END
                + CASE WHEN @RoutingKey IS NOT NULL AND LEN(LTRIM(RTRIM(@RoutingKey))) > 0 THEN 1 ELSE 0 END;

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
            IF @RoutingKey IS NOT NULL AND LEN(LTRIM(RTRIM(@RoutingKey))) > 0
            BEGIN
                SET @mergedHeadersJson = JSON_MODIFY(@mergedHeadersJson, N'$."{{ServiceBrokerHeaders.RoutingKey}}"', @RoutingKey);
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
                            TO SERVICE @targetServiceUri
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
