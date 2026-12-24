using Microsoft.Extensions.Options;

namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Validates <see cref="BrokerSecurityOptions"/> at startup without exposing secrets,
/// certificate passwords, or API key hashes in validation error messages.
/// </summary>
internal sealed class BrokerSecurityOptionsValidator : IValidateOptions<BrokerSecurityOptions>
{
    public ValidateOptionsResult Validate(string? name, BrokerSecurityOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        GrpcSecurityOptions grpc = options.Grpc;
        var errors = new List<string>();

        if (!Enum.IsDefined(grpc.Mode))
        {
            errors.Add($"ServiceBroker:Security:Grpc:Mode '{grpc.Mode}' is not a defined GrpcAuthMode value.");
            return ValidateOptionsResult.Fail(errors);
        }

        ValidateTlsOptions(grpc.Tls, errors);

        switch (grpc.Mode)
        {
            case GrpcAuthMode.None:
                break;

            case GrpcAuthMode.ApiKey:
                ValidateApiKeyMode(grpc, errors);
                break;

            case GrpcAuthMode.JwtBearer:
                ValidateJwtBearerMode(grpc, errors);
                break;

            case GrpcAuthMode.MutualTls:
                ValidateMutualTlsMode(grpc, errors);
                break;
        }

        ValidatePolicies(grpc.Policies, errors);

        return errors.Count > 0
            ? ValidateOptionsResult.Fail(errors)
            : ValidateOptionsResult.Success;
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

    private static void ValidateApiKeyMode(GrpcSecurityOptions grpc, List<string> errors)
    {
        if (grpc.RequireTls && grpc.Tls is null)
        {
            errors.Add("ServiceBroker:Security:Grpc:Tls must be configured when RequireTls is true in ApiKey mode.");
        }

        if (!grpc.ApiKeys.Any(static key => key.Enabled))
        {
            errors.Add("ServiceBroker:Security:Grpc:ApiKeys must contain at least one enabled entry in ApiKey mode.");
        }

        for (int i = 0; i < grpc.ApiKeys.Count; i++)
        {
            ApiKeyCredentialOptions entry = grpc.ApiKeys[i];
            if (string.IsNullOrWhiteSpace(entry.Principal))
            {
                errors.Add($"ServiceBroker:Security:Grpc:ApiKeys[{i}].Principal must be non-empty.");
            }

            if (!IsValidSha256Hex(entry.KeySha256))
            {
                errors.Add($"ServiceBroker:Security:Grpc:ApiKeys[{i}].KeySha256 must be a valid 64-character hexadecimal SHA-256 hash.");
            }
        }
    }

    private static void ValidateJwtBearerMode(GrpcSecurityOptions grpc, List<string> errors)
    {
        if (grpc.RequireTls && grpc.Tls is null)
        {
            errors.Add("ServiceBroker:Security:Grpc:Tls must be configured when RequireTls is true in JwtBearer mode.");
        }

        JwtBearerSecurityOptions? jwt = grpc.JwtBearer;
        if (jwt is null)
        {
            errors.Add("ServiceBroker:Security:Grpc:JwtBearer must be configured in JwtBearer mode.");
            return;
        }

        bool hasAuthority = !string.IsNullOrWhiteSpace(jwt.Authority);
        bool hasMetadataAddress = !string.IsNullOrWhiteSpace(jwt.MetadataAddress);

        if (!hasAuthority && !hasMetadataAddress)
        {
            errors.Add("ServiceBroker:Security:Grpc:JwtBearer must configure Authority or MetadataAddress.");
        }

        if (hasAuthority && !IsValidHttpUri(jwt.Authority))
        {
            errors.Add("ServiceBroker:Security:Grpc:JwtBearer:Authority must be a valid absolute HTTP or HTTPS URI.");
        }

        if (hasMetadataAddress && !IsValidHttpUri(jwt.MetadataAddress))
        {
            errors.Add("ServiceBroker:Security:Grpc:JwtBearer:MetadataAddress must be a valid absolute HTTP or HTTPS URI.");
        }

        if (string.IsNullOrWhiteSpace(jwt.Audience))
        {
            errors.Add("ServiceBroker:Security:Grpc:JwtBearer:Audience must be non-empty.");
        }

        if (jwt.PrincipalClaimTypes.Count == 0 || jwt.PrincipalClaimTypes.Any(string.IsNullOrWhiteSpace))
        {
            errors.Add("ServiceBroker:Security:Grpc:JwtBearer:PrincipalClaimTypes must contain at least one non-empty claim type.");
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
}
