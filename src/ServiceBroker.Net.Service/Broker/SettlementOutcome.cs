namespace ServiceBroker.Net.Service.Broker;

internal readonly record struct SettlementOutcome(bool CommitMessage, bool RollbackOuterTransaction);
