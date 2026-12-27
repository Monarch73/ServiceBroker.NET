using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies allowlist validation rules enforced by <see cref="RecurringScheduleKeyValidator"/>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class RecurringScheduleKeyValidatorTests
{
    [TestMethod]
    [DataRow("a")]
    [DataRow("0")]
    [DataRow("nightly-billing")]
    [DataRow("orders.reconcile:v1")]
    [DataRow("cleanup_1")]
    [DataRow("Job.2026_01:run-now")]
    public void Validate_ValidKeys_ReturnsKeyUnchanged(string key)
    {
        Assert.IsTrue(RecurringScheduleKeyValidator.IsValid(key));
        Assert.AreEqual(key, RecurringScheduleKeyValidator.Validate(key));
    }

    [TestMethod]
    public void Validate_MaxLengthBoundary_Accepts128AndRejects129()
    {
        string exactMax = new('a', RecurringScheduleKeyValidator.MaxScheduleKeyLength);
        string overMax = new('a', RecurringScheduleKeyValidator.MaxScheduleKeyLength + 1);

        Assert.IsTrue(RecurringScheduleKeyValidator.IsValid(exactMax));
        Assert.AreEqual(exactMax, RecurringScheduleKeyValidator.Validate(exactMax));

        Assert.IsFalse(RecurringScheduleKeyValidator.IsValid(overMax));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            RecurringScheduleKeyValidator.Validate(overMax));
    }

    [TestMethod]
    [DataRow(null)]
    [DataRow("")]
    [DataRow(" ")]
    [DataRow(" leading")]
    [DataRow("trailing ")]
    [DataRow("has space")]
    [DataRow("-leading-dash")]
    [DataRow(".leading-dot")]
    [DataRow("_leading-underscore")]
    [DataRow(":leading-colon")]
    [DataRow("slash/key")]
    [DataRow("backslash\\key")]
    [DataRow("query?key")]
    [DataRow("hash#key")]
    [DataRow("ctrl\nkey")]
    [DataRow("ctrl\rkey")]
    [DataRow("ctrl\tkey")]
    [DataRow("unicode-ä")]
    public void Validate_InvalidKeys_ThrowsConfigurationExceptionAndIsValidReturnsFalse(string? key)
    {
        Assert.IsFalse(RecurringScheduleKeyValidator.IsValid(key));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            RecurringScheduleKeyValidator.Validate(key));
    }
}
