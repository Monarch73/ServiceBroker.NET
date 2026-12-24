namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Represents the outcome of evaluating a single <see cref="BrokerAclOperation"/> against configured ACL rules.
/// </summary>
/// <param name="IsAllowed">Whether the operation is permitted.</param>
/// <param name="Reason">A bounded internal diagnostic reason code (never exposed in client error messages).</param>
internal readonly record struct AclEvaluationResult(bool IsAllowed, string Reason);
