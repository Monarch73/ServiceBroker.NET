using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Topology script generation and live <see cref="ProvisioningMode.ValidateOnly"/> catalog audit service
/// (<c>FR-049</c>, <c>NFR-020</c>).
/// </summary>
public sealed class TopologyManagementService
{
    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly ISqlConnectionFactory _connectionFactory;
    private readonly TopologyProvisioner _provisioner;
    private readonly SqlServerTransportOptions _transportOptions;

    /// <summary>
    /// Initializes a new instance of the <see cref="TopologyManagementService"/> class.
    /// </summary>
    public TopologyManagementService(
        ITopologyStateProvider topologyStateProvider,
        ISqlConnectionFactory connectionFactory,
        TopologyProvisioner provisioner,
        IOptions<SqlServerTransportOptions> transportOptions)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(connectionFactory);
        ArgumentNullException.ThrowIfNull(provisioner);
        ArgumentNullException.ThrowIfNull(transportOptions);

        _topologyStateProvider = topologyStateProvider;
        _connectionFactory = connectionFactory;
        _provisioner = provisioner;
        _transportOptions = transportOptions.Value;
    }

    /// <summary>
    /// Generates a deterministic, idempotent, credential-free T-SQL provisioning script (with optional least-privilege grants)
    /// (<c>FR-049</c>, <c>NFR-020</c>).
    /// </summary>
    public TopologyScriptResponse GenerateTopologyScript(string? grantRole = null, string? sqlProducerRole = null)
    {
        ITopologyModel model = _topologyStateProvider.CurrentModel;
        string? normalizedRole = string.IsNullOrWhiteSpace(grantRole) ? null : grantRole.Trim();
        string? normalizedSqlProducerRole = string.IsNullOrWhiteSpace(sqlProducerRole) ? null : sqlProducerRole.Trim();
        string script = TopologyScriptGenerator.GenerateProvisioningScript(
            model,
            normalizedRole,
            includeDlqReceiveGrant: true,
            sqlProducerRoleName: normalizedSqlProducerRole);
        return new TopologyScriptResponse(
            SchemaName: model.SchemaName,
            SchemaVersion: TopologyModel.CurrentSchemaVersion,
            GrantRole: normalizedRole,
            Script: script,
            SqlProducerRole: normalizedSqlProducerRole);
    }

    /// <summary>
    /// Executes a live <see cref="ProvisioningMode.ValidateOnly"/> catalog audit against SQL Server (<c>FR-049</c>).
    /// </summary>
    public async Task<TopologyValidationReport> ValidateTopologyAsync(CancellationToken cancellationToken = default)
    {
        ITopologyModel model = _topologyStateProvider.CurrentModel;
        string target = _connectionFactory.DescribeTarget();
        TopologyOptions validateOptions = _transportOptions.ToTopologyOptions(
            model.Endpoints.Select(static e => new EndpointTopologyDefinition(
                e.EndpointName,
                e.EnableNativePoisonMessageHandling,
                e.DeadLetterEndpoint)));
        validateOptions.ProvisioningMode = ProvisioningMode.ValidateOnly;

        try
        {
            TopologyProvisioningResult result = await _provisioner
                .ProvisionAsync(model, validateOptions, cancellationToken)
                .ConfigureAwait(false);

            return new TopologyValidationReport(
                IsValid: true,
                SqlTarget: target,
                DatabaseName: result.DatabaseName,
                EngineEdition: result.EngineEdition,
                SchemaVersion: result.SchemaVersion,
                MissingObjects: [],
                Errors: []);
        }
        catch (TopologyValidationException ex)
        {
            return new TopologyValidationReport(
                IsValid: false,
                SqlTarget: target,
                DatabaseName: null,
                EngineEdition: null,
                SchemaVersion: null,
                MissingObjects: ex.MissingObjects,
                Errors: [SensitiveDataRedactor.ScrubSecrets(ex.Message)]);
        }
        catch (ServiceBrokerException ex)
        {
            return new TopologyValidationReport(
                IsValid: false,
                SqlTarget: target,
                DatabaseName: null,
                EngineEdition: null,
                SchemaVersion: null,
                MissingObjects: [],
                Errors: [SensitiveDataRedactor.ScrubSecrets(ex.Message)]);
        }
    }
}
