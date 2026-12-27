using System.Net;
using Microsoft.Extensions.Options;

namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Validates <see cref="BrokerSecurityOptions"/> at startup without exposing secrets,
/// certificate passwords, OIDC client secrets, or API key hashes in validation error messages.
/// </summary>
internal sealed class BrokerSecurityOptionsValidator : IValidateOptions<BrokerSecurityOptions>
{
    private const int MinTrustForwardLimit = 1;

    public ValidateOptionsResult Validate(string? name, BrokerSecurityOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        var errors = new List<string>();

        ValidateGrpc(options.Grpc, errors);
        ValidateManagement(options.Management, errors);

        return errors.Count > 0
            ? ValidateOptionsResult.Fail(errors)
            : ValidateOptionsResult.Success;
    }

    private static void ValidateGrpc(GrpcSecurityOptions grpc, List<string> errors)
    {
        if (!Enum.IsDefined(grpc.Mode))
        {
            errors.Add($"ServiceBroker:Security:Grpc:Mode '{grpc.Mode}' is not a defined GrpcAuthMode value.");
            return;
        }

        ValidateTlsOptions(grpc.Tls, errors);

        switch (grpc.Mode)
        {
            case GrpcAuthMode.None:
                break;

            case GrpcAuthMode.ApiKey:
                if (grpc.RequireTls && grpc.Tls is null)
                {
                    errors.Add("ServiceBroker:Security:Grpc:Tls must be configured when RequireTls is true in ApiKey mode.");
                }

                ValidateApiKeys(grpc.ApiKeys, ServiceBrokerServiceDefaults.GrpcSecuritySectionKey, errors);
                break;

            case GrpcAuthMode.JwtBearer:
                if (grpc.RequireTls && grpc.Tls is null)
                {
                    errors.Add("ServiceBroker:Security:Grpc:Tls must be configured when RequireTls is true in JwtBearer mode.");
                }

                ValidateJwtBearer(grpc.JwtBearer, ServiceBrokerServiceDefaults.GrpcSecuritySectionKey, errors);
                break;

            case GrpcAuthMode.MutualTls:
                ValidateMutualTlsMode(grpc, errors);
                break;
        }

        ValidatePolicies(grpc.Policies, errors);
    }

    private static void ValidateManagement(ManagementSecurityOptions management, List<string> errors)
    {
        const string prefix = ServiceBrokerServiceDefaults.ManagementSecuritySectionKey;

        if (!Enum.IsDefined(management.Mode))
        {
            errors.Add($"{prefix}:Mode '{management.Mode}' is not a defined ManagementAuthMode value.");
            return;
        }

        ValidateRoleMappings(management.Roles, prefix, errors);

        switch (management.Mode)
        {
            case ManagementAuthMode.Anonymous:
                break;

            case ManagementAuthMode.ApiKey:
                ValidateApiKeys(management.ApiKeys, prefix, errors);
                break;

            case ManagementAuthMode.JwtBearer:
                ValidateJwtBearer(management.JwtBearer, prefix, errors);
                break;

            case ManagementAuthMode.OpenIdConnect:
                ValidateOpenIdConnect(management.OpenIdConnect, prefix, errors);
                break;

            case ManagementAuthMode.ForwardedHeaders:
                ValidateForwardedHeaders(management.ForwardedHeaders, prefix, errors);
                break;
        }
    }

    private static void ValidateRoleMappings(ManagementRoleMappingOptions? roles, string prefix, List<string> errors)
    {
        if (roles is null)
        {
            errors.Add($"{prefix}:Roles must be configured.");
            return;
        }

        ValidateNonEmptyStringList(roles.ViewerRoles, $"{prefix}:Roles:ViewerRoles", errors);
        ValidateNonEmptyStringList(roles.OperatorRoles, $"{prefix}:Roles:OperatorRoles", errors);
        ValidateNonEmptyStringList(roles.AdminRoles, $"{prefix}:Roles:AdminRoles", errors);
        ValidateNonEmptyStringList(roles.PayloadReaderRoles, $"{prefix}:Roles:PayloadReaderRoles", errors);
    }

    private static void ValidateTlsOptions(GrpcTlsOptions? tls, List<string> errors)
    {
        if (tls is null)
        {
            return;
        }

        if (string.IsNullOrWhiteSpace(tls.CertificatePath))
        {
            errors.Add("ServiceBroker:Security:Grpc:Tls:CertificatePath is required when Tls is configured.");
        }
        else if (!File.Exists(tls.CertificatePath))
        {
            errors.Add("ServiceBroker:Security:Grpc:Tls:CertificatePath does not point to an existing file.");
        }

        if (!string.IsNullOrWhiteSpace(tls.CertificateKeyPath) && !File.Exists(tls.CertificateKeyPath))
        {
            errors.Add("ServiceBroker:Security:Grpc:Tls:CertificateKeyPath does not point to an existing file.");
        }
    }

    private static void ValidateApiKeys(List<ApiKeyCredentialOptions> apiKeys, string sectionPrefix, List<string> errors)
    {
        if (!apiKeys.Any(static key => key.Enabled))
        {
            errors.Add($"{sectionPrefix}:ApiKeys must contain at least one enabled entry in ApiKey mode.");
        }

        for (int i = 0; i < apiKeys.Count; i++)
        {
            ApiKeyCredentialOptions entry = apiKeys[i];
            if (string.IsNullOrWhiteSpace(entry.Principal))
            {
                errors.Add($"{sectionPrefix}:ApiKeys[{i}].Principal must be non-empty.");
            }

            if (!IsValidSha256Hex(entry.KeySha256))
            {
                errors.Add($"{sectionPrefix}:ApiKeys[{i}].KeySha256 must be a valid 64-character hexadecimal SHA-256 hash.");
            }
        }
    }

    private static void ValidateJwtBearer(JwtBearerSecurityOptions? jwt, string sectionPrefix, List<string> errors)
    {
        if (jwt is null)
        {
            errors.Add($"{sectionPrefix}:JwtBearer must be configured in JwtBearer mode.");
            return;
        }

        ValidateAuthorityAndMetadata(jwt.Authority, jwt.MetadataAddress, $"{sectionPrefix}:JwtBearer", errors);

        if (string.IsNullOrWhiteSpace(jwt.Audience))
        {
            errors.Add($"{sectionPrefix}:JwtBearer:Audience must be non-empty.");
        }

        ValidateNonEmptyStringList(jwt.PrincipalClaimTypes, $"{sectionPrefix}:JwtBearer:PrincipalClaimTypes", errors);
    }

    private static void ValidateOpenIdConnect(OpenIdConnectSecurityOptions? oidc, string sectionPrefix, List<string> errors)
    {
        string oidcPrefix = $"{sectionPrefix}:OpenIdConnect";
        if (oidc is null)
        {
            errors.Add($"{oidcPrefix} must be configured in OpenIdConnect mode.");
            return;
        }

        ValidateAuthorityAndMetadata(oidc.Authority, oidc.MetadataAddress, oidcPrefix, errors);

        if (string.IsNullOrWhiteSpace(oidc.ClientId))
        {
            errors.Add($"{oidcPrefix}:ClientId must be non-empty.");
        }

        if (!IsValidRelativeCallbackPath(oidc.CallbackPath))
        {
            errors.Add($"{oidcPrefix}:CallbackPath must start with '/' and contain no control characters.");
        }

        if (!IsValidRelativeCallbackPath(oidc.SignedOutCallbackPath))
        {
            errors.Add($"{oidcPrefix}:SignedOutCallbackPath must start with '/' and contain no control characters.");
        }

        if (oidc.CookieExpiration <= TimeSpan.Zero)
        {
            errors.Add($"{oidcPrefix}:CookieExpiration must be greater than zero.");
        }

        if (string.IsNullOrWhiteSpace(oidc.CookieName))
        {
            errors.Add($"{oidcPrefix}:CookieName must be non-empty.");
        }

        ValidateNonEmptyStringList(oidc.PrincipalClaimTypes, $"{oidcPrefix}:PrincipalClaimTypes", errors);

        for (int i = 0; i < oidc.Scopes.Count; i++)
        {
            if (string.IsNullOrWhiteSpace(oidc.Scopes[i]))
            {
                errors.Add($"{oidcPrefix}:Scopes[{i}] must not be empty or whitespace.");
            }
        }
    }

    private static void ValidateForwardedHeaders(ForwardedHeadersSecurityOptions? forwarded, string sectionPrefix, List<string> errors)
    {
        string forwardedPrefix = $"{sectionPrefix}:ForwardedHeaders";
        if (forwarded is null)
        {
            errors.Add($"{forwardedPrefix} must be configured in ForwardedHeaders mode.");
            return;
        }

        if (string.IsNullOrWhiteSpace(forwarded.UserHeaderName))
        {
            errors.Add($"{forwardedPrefix}:UserHeaderName must be non-empty.");
        }

        if (forwarded.RoleDelimiters.Count == 0)
        {
            errors.Add($"{forwardedPrefix}:RoleDelimiters must contain at least one delimiter.");
        }
        else
        {
            for (int i = 0; i < forwarded.RoleDelimiters.Count; i++)
            {
                if (string.IsNullOrEmpty(forwarded.RoleDelimiters[i]))
                {
                    errors.Add($"{forwardedPrefix}:RoleDelimiters[{i}] must not be empty.");
                }
            }
        }

        if (forwarded.TrustForwardLimit is < MinTrustForwardLimit or > ServiceBrokerServiceDefaults.MaxTrustForwardLimit)
        {
            errors.Add(
                $"{forwardedPrefix}:TrustForwardLimit must be between {MinTrustForwardLimit} and {ServiceBrokerServiceDefaults.MaxTrustForwardLimit}.");
        }

        if (forwarded.TrustedProxies.Count == 0 && forwarded.TrustedNetworks.Count == 0)
        {
            errors.Add($"{forwardedPrefix} must configure at least one entry in TrustedProxies or TrustedNetworks.");
        }

        for (int i = 0; i < forwarded.TrustedProxies.Count; i++)
        {
            if (!IPAddress.TryParse(forwarded.TrustedProxies[i], out _))
            {
                errors.Add($"{forwardedPrefix}:TrustedProxies[{i}] must be a valid IP address.");
            }
        }

        for (int i = 0; i < forwarded.TrustedNetworks.Count; i++)
        {
            string entry = forwarded.TrustedNetworks[i];
            if (!IPNetwork.TryParse(entry, out IPNetwork network))
            {
                errors.Add($"{forwardedPrefix}:TrustedNetworks[{i}] must be a valid CIDR network.");
                continue;
            }

            if (network.PrefixLength == 0)
            {
                errors.Add($"{forwardedPrefix}:TrustedNetworks[{i}] must not use a catch-all CIDR prefix (0.0.0.0/0 or ::/0).");
            }
        }
    }

    private static void ValidateAuthorityAndMetadata(string? authority, string? metadataAddress, string prefix, List<string> errors)
    {
        bool hasAuthority = !string.IsNullOrWhiteSpace(authority);
        bool hasMetadataAddress = !string.IsNullOrWhiteSpace(metadataAddress);

        if (!hasAuthority && !hasMetadataAddress)
        {
            errors.Add($"{prefix} must configure Authority or MetadataAddress.");
        }

        if (hasAuthority && !IsValidHttpUri(authority))
        {
            errors.Add($"{prefix}:Authority must be a valid absolute HTTP or HTTPS URI.");
        }

        if (hasMetadataAddress && !IsValidHttpUri(metadataAddress))
        {
            errors.Add($"{prefix}:MetadataAddress must be a valid absolute HTTP or HTTPS URI.");
        }
    }

    private static void ValidateNonEmptyStringList(List<string> values, string path, List<string> errors)
    {
        if (values.Count == 0)
        {
            errors.Add($"{path} must contain at least one non-empty value.");
            return;
        }

        for (int i = 0; i < values.Count; i++)
        {
            if (string.IsNullOrWhiteSpace(values[i]))
            {
                errors.Add($"{path}[{i}] must not be empty or whitespace.");
            }
        }
    }

    private static void ValidateMutualTlsMode(GrpcSecurityOptions grpc, List<string> errors)
    {
        if (grpc.Tls is null || string.IsNullOrWhiteSpace(grpc.Tls.CertificatePath))
        {
            errors.Add("ServiceBroker:Security:Grpc:Tls with CertificatePath is required in MutualTls mode.");
        }

        MutualTlsSecurityOptions? mutualTls = grpc.MutualTls;
        if (mutualTls is null)
        {
            errors.Add("ServiceBroker:Security:Grpc:MutualTls must be configured in MutualTls mode.");
            return;
        }

        for (int i = 0; i < mutualTls.TrustedCaCertificatePaths.Count; i++)
        {
            string path = mutualTls.TrustedCaCertificatePaths[i];
            if (string.IsNullOrWhiteSpace(path) || !File.Exists(path))
            {
                errors.Add($"ServiceBroker:Security:Grpc:MutualTls:TrustedCaCertificatePaths[{i}] must point to an existing file.");
            }
        }

        if (!mutualTls.ClientCertificateMappings.Any(static mapping => mapping.Enabled))
        {
            errors.Add("ServiceBroker:Security:Grpc:MutualTls:ClientCertificateMappings must contain at least one enabled entry in MutualTls mode.");
        }

        for (int i = 0; i < mutualTls.ClientCertificateMappings.Count; i++)
        {
            ClientCertificatePrincipalMapping mapping = mutualTls.ClientCertificateMappings[i];
            if (string.IsNullOrWhiteSpace(mapping.Principal))
            {
                errors.Add($"ServiceBroker:Security:Grpc:MutualTls:ClientCertificateMappings[{i}].Principal must be non-empty.");
            }

            bool hasSelector = !string.IsNullOrWhiteSpace(mapping.Thumbprint)
                || !string.IsNullOrWhiteSpace(mapping.SubjectCommonName)
                || !string.IsNullOrWhiteSpace(mapping.SanDnsName);

            if (!hasSelector)
            {
                errors.Add(
                    $"ServiceBroker:Security:Grpc:MutualTls:ClientCertificateMappings[{i}] must specify at least one selector (Thumbprint, SubjectCommonName, or SanDnsName).");
            }
        }
    }

    private static void ValidatePolicies(List<EndpointAclRule> policies, List<string> errors)
    {
        for (int i = 0; i < policies.Count; i++)
        {
            EndpointAclRule rule = policies[i];
            if (string.IsNullOrWhiteSpace(rule.Principal) && string.IsNullOrWhiteSpace(rule.Role))
            {
                errors.Add($"ServiceBroker:Security:Grpc:Policies[{i}] must specify Principal or Role.");
            }

            ValidatePatternList(rule.AllowSend, i, nameof(EndpointAclRule.AllowSend), errors);
            ValidatePatternList(rule.AllowPublish, i, nameof(EndpointAclRule.AllowPublish), errors);
            ValidatePatternList(rule.AllowConsume, i, nameof(EndpointAclRule.AllowConsume), errors);
            ValidatePatternList(rule.AllowRequest, i, nameof(EndpointAclRule.AllowRequest), errors);
            ValidatePatternList(rule.AllowRegisterEndpoint, i, nameof(EndpointAclRule.AllowRegisterEndpoint), errors);
            ValidatePatternList(rule.AllowScheduleSend, i, nameof(EndpointAclRule.AllowScheduleSend), errors);
            ValidatePatternList(rule.AllowSchedulePublish, i, nameof(EndpointAclRule.AllowSchedulePublish), errors);
            ValidatePatternList(rule.AllowManageRecurringSchedules, i, nameof(EndpointAclRule.AllowManageRecurringSchedules), errors);
        }
    }

    private static void ValidatePatternList(List<string> patterns, int ruleIndex, string propertyName, List<string> errors)
    {
        for (int j = 0; j < patterns.Count; j++)
        {
            if (string.IsNullOrWhiteSpace(patterns[j]))
            {
                errors.Add($"ServiceBroker:Security:Grpc:Policies[{ruleIndex}].{propertyName}[{j}] must not be empty or whitespace.");
            }
        }
    }

    private static bool IsValidSha256Hex(string? hex)
    {
        if (string.IsNullOrEmpty(hex) || hex.Length != ServiceBrokerServiceDefaults.Sha256HexLength)
        {
            return false;
        }

        foreach (char c in hex)
        {
            if (!char.IsAsciiHexDigit(c))
            {
                return false;
            }
        }

        return true;
    }

    private static bool IsValidHttpUri(string? value) =>
        Uri.TryCreate(value, UriKind.Absolute, out Uri? uri)
        && (string.Equals(uri.Scheme, Uri.UriSchemeHttp, StringComparison.OrdinalIgnoreCase)
            || string.Equals(uri.Scheme, Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase));

    private static bool IsValidRelativeCallbackPath(string? value) =>
        !string.IsNullOrWhiteSpace(value)
        && value.StartsWith('/')
        && !value.Any(char.IsControl);
}
