using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies routing key, topic pattern, and header filter validation, <see cref="SubscriptionBindingKey"/> determinism,
/// and <see cref="SubscriptionBinding"/> construction.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class RoutingKeyValidatorTests
{
    private const string Urn = "urn:message:orders:order-created:v1";

    [TestMethod]
    [DataRow("orders")]
    [DataRow("orders.eu.created")]
    [DataRow("a_1.B-2.c")]
    [DataRow("-._")]
    public void ValidateRoutingKey_ValidKey_ReturnsKeyUnchanged(string routingKey)
    {
        Assert.AreEqual(routingKey, RoutingKeyValidator.ValidateRoutingKey(routingKey));
        Assert.AreEqual(routingKey, RoutingKeyValidator.ValidateOptionalRoutingKey(routingKey));
        Assert.AreEqual(routingKey, RoutingKeyValidator.ValidateAndNormalizePattern(routingKey));
    }

    [TestMethod]
    [DataRow(null)]
    [DataRow("")]
    [DataRow(" ")]
    [DataRow("orders eu")]
    [DataRow(" orders")]
    [DataRow("orders\n")]
    [DataRow("orders\0eu")]
    [DataRow("orders.*")]
    [DataRow("orders.#")]
    [DataRow("*")]
    [DataRow("orders..created")]
    [DataRow(".orders")]
    [DataRow("orders.")]
    [DataRow(".")]
    [DataRow("orders/eu")]
    [DataRow("b\u00FCro")]
    [DataRow("orders.\u0661")]
    public void ValidateRoutingKey_InvalidKey_Throws(string? routingKey) =>
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => RoutingKeyValidator.ValidateRoutingKey(routingKey!));

    [TestMethod]
    public void ValidateRoutingKey_LengthAndSegmentBoundaries_AreEnforcedForKeysAndPatterns()
    {
        string maxLength = new('a', 255);
        string maxSegments = RepeatSegment("a", 64);

        Assert.AreEqual(maxLength, RoutingKeyValidator.ValidateRoutingKey(maxLength));
        Assert.AreEqual(maxSegments, RoutingKeyValidator.ValidateRoutingKey(maxSegments));
        Assert.AreEqual(maxLength, RoutingKeyValidator.ValidateAndNormalizePattern(maxLength));
        Assert.AreEqual(maxSegments, RoutingKeyValidator.ValidateAndNormalizePattern(maxSegments));

        foreach (string tooLarge in new[] { new string('a', 256), RepeatSegment("a", 65) })
        {
            Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => RoutingKeyValidator.ValidateRoutingKey(tooLarge));
            Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => RoutingKeyValidator.ValidateAndNormalizePattern(tooLarge));
        }

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => RoutingKeyValidator.ValidateAndNormalizePattern(RepeatSegment("#", 65)));
    }

    [TestMethod]
    public void ValidateRoutingKey_ControlCharacter_IsNotEchoedInMessage()
    {
        ServiceBrokerConfigurationException exception = Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => RoutingKeyValidator.ValidateRoutingKey("orders\nforged"));

        Assert.DoesNotContain("\n", exception.Message);
        Assert.Contains("U+000A", exception.Message);
    }

    [TestMethod]
    public void ValidateOptionalRoutingKey_NullOrEmpty_ReturnsNull()
    {
        Assert.IsNull(RoutingKeyValidator.ValidateOptionalRoutingKey(null));
        Assert.IsNull(RoutingKeyValidator.ValidateOptionalRoutingKey(string.Empty));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => RoutingKeyValidator.ValidateOptionalRoutingKey(" "));
    }

    [TestMethod]
    [DataRow("*", "*")]
    [DataRow("#", "#")]
    [DataRow("orders.eu.*", "orders.eu.*")]
    [DataRow("orders.#", "orders.#")]
    [DataRow("#.audit", "#.audit")]
    [DataRow("*.eu.#", "*.eu.#")]
    [DataRow("orders.*.*", "orders.*.*")]
    [DataRow("orders.#.#", "orders.#")]
    [DataRow("#.#.#", "#")]
    [DataRow("#.#.a.#.#", "#.a.#")]
    [DataRow("#.*.#", "#.*.#")]
    public void ValidateAndNormalizePattern_ValidPattern_CollapsesConsecutiveHashes(string pattern, string expected) =>
        Assert.AreEqual(expected, RoutingKeyValidator.ValidateAndNormalizePattern(pattern));

    [TestMethod]
    [DataRow(null)]
    [DataRow("")]
    [DataRow(" ")]
    [DataRow("ord*")]
    [DataRow("a#b")]
    [DataRow("**")]
    [DataRow("##")]
    [DataRow("a..b")]
    [DataRow(".a")]
    [DataRow("a.")]
    [DataRow("orders. *")]
    [DataRow("orders.eu\t")]
    public void ValidateAndNormalizePattern_InvalidPattern_Throws(string? pattern) =>
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => RoutingKeyValidator.ValidateAndNormalizePattern(pattern!));

    [TestMethod]
    public void ValidateAndNormalizeHeaderFilters_NullOrEmpty_ReturnsNull()
    {
        Assert.IsNull(RoutingKeyValidator.ValidateAndNormalizeHeaderFilters(null));
        Assert.IsNull(RoutingKeyValidator.ValidateAndNormalizeHeaderFilters([]));
    }

    [TestMethod]
    public void ValidateAndNormalizeHeaderFilters_ValidFilters_ReturnsIndependentCaseInsensitiveCopy()
    {
        var source = new Dictionary<string, string>
        {
            [ServiceBrokerHeaders.Source] = ServiceBrokerHeaders.Sources.TSql,
            ["Region"] = "EU",
            ["empty"] = string.Empty,
            [new string('k', 256)] = new('v', 4_096),
        };

        IReadOnlyDictionary<string, string>? normalized = RoutingKeyValidator.ValidateAndNormalizeHeaderFilters(source);
        source["Region"] = "US";

        Assert.IsNotNull(normalized);
        Assert.HasCount(4, normalized);
        Assert.AreEqual("tsql", normalized["SB-SOURCE"]);
        Assert.AreEqual("EU", normalized["region"]);
        Assert.AreEqual(string.Empty, normalized["empty"]);
    }

    [TestMethod]
    public void ValidateAndNormalizeHeaderFilters_FilterCountBoundary_IsEnforced()
    {
        static IEnumerable<KeyValuePair<string, string>> CreateFilters(int count) =>
            Enumerable.Range(0, count).Select(static i => KeyValuePair.Create($"h{i}", "v"));

        Assert.HasCount(32, RoutingKeyValidator.ValidateAndNormalizeHeaderFilters(CreateFilters(32))!);
        AssertInvalidFilters(CreateFilters(33));
    }

    [TestMethod]
    public void ValidateAndNormalizeHeaderFilters_InvalidEntry_Throws()
    {
        AssertInvalidFilters([KeyValuePair.Create<string, string>(null!, "v")]);
        AssertInvalidFilters([KeyValuePair.Create(" ", "v")]);
        AssertInvalidFilters([KeyValuePair.Create(new string('k', 257), "v")]);
        foreach (string key in new[] { "stra\u00DFe", "\u017F", "\u0131", "\u0130", "\u212A", "a\tb", "a\u007F" })
        {
            AssertInvalidFilters([KeyValuePair.Create(key, "v")]);
        }

        AssertInvalidFilters([KeyValuePair.Create<string, string>("k", null!)]);
        AssertInvalidFilters([KeyValuePair.Create("k", new string('v', 4_097))]);
    }

    [TestMethod]
    public void ValidateAndNormalizeHeaderFilters_DuplicateKeys_AllowsIdenticalAndRejectsConflictingValues()
    {
        IReadOnlyDictionary<string, string>? normalized = RoutingKeyValidator.ValidateAndNormalizeHeaderFilters(
            [KeyValuePair.Create("region", "EU"), KeyValuePair.Create("REGION", "EU")]);

        Assert.HasCount(1, normalized!);
        AssertInvalidFilters([KeyValuePair.Create("region", "EU"), KeyValuePair.Create("REGION", "eu")]);
    }

    [TestMethod]
    public void SubscriptionBindingKey_KnownInput_MatchesPersistedCanonicalForm()
    {
        // SHA-256 over big-endian length-prefixed UTF-8: "orders.eu.*", "all", "region", "EU", "x-tenant", "acme".
        // Computed independently. The key is stored in SQL, so this value must never change.
        string bindingKey = SubscriptionBindingKey.Compute(
            "orders.eu.*",
            new Dictionary<string, string> { ["X-Tenant"] = "acme", ["Region"] = "EU" });

        Assert.AreEqual("4d952262b9e28615a0df7ad32bb44de49a2270284f19a0568ca19f38e34e6b80", bindingKey);
        Assert.AreEqual(SubscriptionBindingKey.MaxLength, bindingKey.Length);
    }

    [TestMethod]
    public void SubscriptionBindingKey_HeaderOrderAndKeyCasing_DoNotAffectKey()
    {
        string first = SubscriptionBindingKey.Compute(null, new Dictionary<string, string> { ["a"] = "1", ["B"] = "2" });
        string second = SubscriptionBindingKey.Compute(null, new Dictionary<string, string> { ["b"] = "2", ["A"] = "1" });

        Assert.AreEqual(first, second);
    }

    [TestMethod]
    public void SubscriptionBindingKey_WithoutFilters_IsEmpty()
    {
        Assert.AreEqual(string.Empty, SubscriptionBindingKey.Compute(null, null));
        Assert.AreEqual(string.Empty, SubscriptionBindingKey.Compute(null, new Dictionary<string, string>(), HeaderMatchMode.Any));
    }

    [TestMethod]
    public void SubscriptionBindingKey_DifferentFilters_ProduceDistinctKeys()
    {
        var headers = new Dictionary<string, string> { ["region"] = "EU" };
        string[] keys =
        [
            SubscriptionBindingKey.Compute(null, headers),
            SubscriptionBindingKey.Compute(null, headers, HeaderMatchMode.Any),
            SubscriptionBindingKey.Compute("orders.*", headers),
            SubscriptionBindingKey.Compute("orders.*", null),
            SubscriptionBindingKey.Compute("orders.#", null),
            SubscriptionBindingKey.Compute("Orders.#", null),
            SubscriptionBindingKey.Compute(null, new Dictionary<string, string> { ["region"] = "eu" }),
            SubscriptionBindingKey.Compute(null, new Dictionary<string, string> { ["regionE"] = "U" }),
        ];

        Assert.AreEqual(keys.Length, keys.Distinct(StringComparer.Ordinal).Count());
    }

    [TestMethod]
    public void SubscriptionBinding_CreateUnfiltered_HasEmptyBindingKeyAndNoFilters()
    {
        SubscriptionBinding binding = SubscriptionBinding.CreateUnfiltered(Urn);

        Assert.AreEqual(Urn, binding.MessageTypeUrn);
        Assert.AreEqual(string.Empty, binding.BindingKey);
        Assert.IsNull(binding.RoutingKeyPattern);
        Assert.IsNull(binding.HeaderFilters);
        Assert.AreEqual(HeaderMatchMode.All, binding.HeaderMatchMode);
        Assert.IsFalse(binding.IsFiltered);
        Assert.AreEqual(binding, SubscriptionBinding.Create(Urn, headerFilters: []));
    }

    [TestMethod]
    public void SubscriptionBinding_Create_NormalizesFiltersAndComputesKey()
    {
        SubscriptionBinding binding = SubscriptionBinding.Create(
            Urn, "orders.#.#", [KeyValuePair.Create("Region", "EU")], HeaderMatchMode.Any);

        Assert.AreEqual("orders.#", binding.RoutingKeyPattern);
        Assert.AreEqual("EU", binding.HeaderFilters!["region"]);
        Assert.AreEqual(HeaderMatchMode.Any, binding.HeaderMatchMode);
        Assert.IsTrue(binding.IsFiltered);
        Assert.AreEqual(
            SubscriptionBindingKey.Compute(binding.RoutingKeyPattern, binding.HeaderFilters, HeaderMatchMode.Any),
            binding.BindingKey);
    }

    [TestMethod]
    public void SubscriptionBinding_Create_InvalidArguments_Throws()
    {
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => SubscriptionBinding.Create(" "));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => SubscriptionBinding.Create("not a urn"));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => SubscriptionBinding.Create(Urn, headerMatchMode: (HeaderMatchMode)42));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => SubscriptionBinding.Create(Urn, string.Empty));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => SubscriptionBinding.Create(Urn, "ord*"));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => SubscriptionBinding.Create(Urn, headerFilters: [KeyValuePair.Create("", "v")]));
    }

    [TestMethod]
    public void SubscriptionBinding_Equality_ComparesFiltersByValue()
    {
        SubscriptionBinding first = SubscriptionBinding.Create(
            Urn, "orders.#.#", [KeyValuePair.Create("a", "1"), KeyValuePair.Create("b", "2")]);
        SubscriptionBinding second = SubscriptionBinding.Create(
            Urn, "orders.#", [KeyValuePair.Create("B", "2"), KeyValuePair.Create("A", "1")]);

        Assert.AreEqual(first, second);
        Assert.AreEqual(first.GetHashCode(), second.GetHashCode());
        Assert.AreNotEqual(first, SubscriptionBinding.Create(Urn, "orders.#"));
        Assert.AreNotEqual(SubscriptionBinding.Create(Urn), SubscriptionBinding.Create("urn:message:other:v1"));
    }

    [TestMethod]
    public void SubscriptionBinding_MatchModeWithoutHeaderFilters_IsIrrelevant()
    {
        SubscriptionBinding all = SubscriptionBinding.Create(Urn, "orders.*");
        SubscriptionBinding any = SubscriptionBinding.Create(Urn, "orders.*", headerMatchMode: HeaderMatchMode.Any);

        Assert.AreEqual(
            SubscriptionBindingKey.Compute("orders.*", null),
            SubscriptionBindingKey.Compute("orders.*", new Dictionary<string, string>(), HeaderMatchMode.Any));
        Assert.AreEqual(all.BindingKey, any.BindingKey);
        Assert.AreEqual(all, any);
        Assert.AreEqual(HeaderMatchMode.All, any.HeaderMatchMode);
        Assert.AreEqual(
            SubscriptionBinding.CreateUnfiltered(Urn), SubscriptionBinding.Create(Urn, headerMatchMode: HeaderMatchMode.Any));
    }

    [TestMethod]
    public void SubscriptionBinding_HeaderFilters_CannotBeMutatedThroughCast()
    {
        SubscriptionBinding binding = SubscriptionBinding.Create(Urn, headerFilters: [KeyValuePair.Create("region", "EU")]);

        Assert.IsNotInstanceOfType<Dictionary<string, string>>(binding.HeaderFilters);
        var filters = (IDictionary<string, string>)binding.HeaderFilters!;
        Assert.ThrowsExactly<NotSupportedException>(() => filters["region"] = "US");
    }

    private static void AssertInvalidFilters(IEnumerable<KeyValuePair<string, string>> filters) =>
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => RoutingKeyValidator.ValidateAndNormalizeHeaderFilters(filters));

    private static string RepeatSegment(string segment, int count) => string.Join('.', Enumerable.Repeat(segment, count));
}
