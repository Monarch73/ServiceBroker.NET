using System.Diagnostics;
using System.Text;
using System.Text.Json.Nodes;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies topic wildcard and header matching, effective routing key resolution, bounded matching cost,
/// and the envelope <c>routingKey</c> round-trip.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class SubscriptionRouteMatcherTests
{
    private const string Urn = "urn:message:orders:order-created:v1";

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    [DataRow(null, null, true)]
    [DataRow(null, "orders.eu", true)]
    [DataRow("orders.eu", "orders.eu", true)]
    [DataRow("orders.eu", "orders.us", false)]
    [DataRow("orders.eu", "orders", false)]
    [DataRow("orders", "orders.eu", false)]
    [DataRow("orders.eu", "orders.EU", false)]
    [DataRow("orders.*", "orders.eu", true)]
    [DataRow("orders.*", "orders", false)]
    [DataRow("orders.*", "orders.eu.created", false)]
    [DataRow("*.eu.*", "orders.eu.created", true)]
    [DataRow("*.*", "orders", false)]
    [DataRow("*", "orders", true)]
    [DataRow("*", null, false)]
    [DataRow("*", "", false)]
    [DataRow("orders", null, false)]
    [DataRow("#", null, true)]
    [DataRow("#", "", true)]
    [DataRow("#", "orders", true)]
    [DataRow("#", "orders.eu.created", true)]
    [DataRow("#.*", null, false)]
    [DataRow("orders.#", "orders", true)]
    [DataRow("orders.#", "orders.eu", true)]
    [DataRow("orders.#", "orders.eu.created.v1", true)]
    [DataRow("orders.#", "invoices.eu", false)]
    [DataRow("orders.#", null, false)]
    [DataRow("#.audit", "audit", true)]
    [DataRow("#.audit", "orders.eu.audit", true)]
    [DataRow("#.audit", "orders.audit.eu", false)]
    [DataRow("a.#.z", "a.z", true)]
    [DataRow("a.#.z", "a.b.c.z", true)]
    [DataRow("a.#.z", "a.b.c", false)]
    [DataRow("#.a.b", "a.a.b", true)]
    [DataRow("#.a.b", "a.b.a.b", true)]
    [DataRow("#.a.b", "a.b.a", false)]
    [DataRow("#.*", "a", true)]
    [DataRow("*.#.*", "a", false)]
    [DataRow("*.#.*", "a.b", true)]
    [DataRow("#.a.#.b.#", "x.a.y.b.z", true)]
    [DataRow("#.a.#.b.#", "x.b.y.a.z", false)]
    public void IsTopicMatch_PatternAndKey_ReturnsExpected(string? pattern, string? routingKey, bool expected)
    {
        Assert.AreEqual(expected, SubscriptionRouteMatcher.IsTopicMatch(pattern, routingKey));
        Assert.AreEqual(expected, SubscriptionRouteMatcher.IsMatch(SubscriptionBinding.Create(Urn, pattern), routingKey, null));
    }

    [TestMethod]
    public void IsTopicMatch_AllSmallPatternsAndKeys_AgreesWithRecursiveDefinition()
    {
        string[][] keys = [[], .. EnumerateSequences(["a", "b"], 5)];
        foreach (string[] pattern in EnumerateSequences(["a", "b", "*", "#"], 5))
        {
            string normalized = RoutingKeyValidator.ValidateAndNormalizePattern(string.Join('.', pattern));
            foreach (string[] key in keys)
            {
                string routingKey = string.Join('.', key);
                Assert.AreEqual(
                    MatchesByDefinition(pattern, key),
                    SubscriptionRouteMatcher.IsTopicMatch(normalized, routingKey),
                    $"Pattern '{normalized}', key '{routingKey}'.");
            }
        }
    }

    [TestMethod]
    public void IsTopicMatch_KeySegmentLimit_RejectsOversizedKey()
    {
        Assert.IsTrue(SubscriptionRouteMatcher.IsTopicMatch("#", RepeatSegments("a", 64)));
        Assert.IsFalse(SubscriptionRouteMatcher.IsTopicMatch("#", RepeatSegments("a", 65)));
        Assert.IsFalse(SubscriptionRouteMatcher.IsTopicMatch("#", RepeatSegments("a", 5_000)));
    }

    [TestMethod]
    [DataRow(HeaderMatchMode.All, "EU", "gold", true)]
    [DataRow(HeaderMatchMode.All, "EU", "silver", false)]
    [DataRow(HeaderMatchMode.All, "EU", null, false)]
    [DataRow(HeaderMatchMode.All, "eu", "gold", false)]
    [DataRow(HeaderMatchMode.Any, "EU", "silver", true)]
    [DataRow(HeaderMatchMode.Any, null, "gold", true)]
    [DataRow(HeaderMatchMode.Any, "eu", "silver", false)]
    [DataRow(HeaderMatchMode.Any, null, null, false)]
    public void IsHeaderMatch_AllAndAny_ReturnExpected(HeaderMatchMode mode, string? region, string? tier, bool expected)
    {
        Dictionary<string, string> filters = CreateHeaders(("region", "EU"), ("tier", "gold"));
        Dictionary<string, string> headers = CreateHeaders(("other", "x"));
        if (region is not null)
        {
            headers["REGION"] = region;
        }

        if (tier is not null)
        {
            headers["Tier"] = tier;
        }

        Assert.AreEqual(expected, SubscriptionRouteMatcher.IsHeaderMatch(filters, mode, headers));
        Assert.AreEqual(expected, SubscriptionRouteMatcher.IsHeaderMatch(filters.AsReadOnly(), mode, headers));
        Assert.AreEqual(
            expected,
            SubscriptionRouteMatcher.IsHeaderMatch(filters, mode, new Dictionary<string, string>(headers, StringComparer.Ordinal)),
            "Headers with case-sensitive keys must match the same way.");
    }

    [TestMethod]
    [DataRow(HeaderMatchMode.All)]
    [DataRow(HeaderMatchMode.Any)]
    public void IsHeaderMatch_MissingFiltersOrHeaders_ReturnsExpected(HeaderMatchMode mode)
    {
        Dictionary<string, string> filters = CreateHeaders(("region", "EU"));

        Assert.IsTrue(SubscriptionRouteMatcher.IsHeaderMatch(null, mode, null));
        Assert.IsTrue(SubscriptionRouteMatcher.IsHeaderMatch(CreateHeaders(), mode, filters));
        Assert.IsFalse(SubscriptionRouteMatcher.IsHeaderMatch(filters, mode, null));
        Assert.IsFalse(SubscriptionRouteMatcher.IsHeaderMatch(filters, mode, CreateHeaders()));
    }

    [TestMethod]
    public void IsHeaderMatch_EmptyValueAndSystemHeader_MatchExactly()
    {
        Dictionary<string, string> emptyFilter = CreateHeaders(("flag", ""));
        Dictionary<string, string> sourceFilter = CreateHeaders((ServiceBrokerHeaders.Source, ServiceBrokerHeaders.Sources.TSql));

        Assert.IsTrue(SubscriptionRouteMatcher.IsHeaderMatch(emptyFilter, HeaderMatchMode.All, CreateHeaders(("flag", ""))));
        Assert.IsFalse(SubscriptionRouteMatcher.IsHeaderMatch(emptyFilter, HeaderMatchMode.All, CreateHeaders(("flag", "x"))));
        Assert.IsFalse(SubscriptionRouteMatcher.IsHeaderMatch(emptyFilter, HeaderMatchMode.All, CreateHeaders(("other", ""))));
        Assert.IsTrue(SubscriptionRouteMatcher.IsHeaderMatch(sourceFilter, HeaderMatchMode.All, CreateHeaders(("sb-source", "tsql"))));
        Assert.IsFalse(SubscriptionRouteMatcher.IsHeaderMatch(sourceFilter, HeaderMatchMode.All, CreateHeaders(("sb-source", "TSQL"))));
    }

    [TestMethod]
    public void IsMatch_CombinedBinding_RequiresTopicAndHeaders()
    {
        SubscriptionBinding binding = SubscriptionBinding.Create(Urn, "orders.#", CreateHeaders(("region", "EU")));

        Assert.IsTrue(SubscriptionRouteMatcher.IsMatch(binding, "orders.created", CreateHeaders(("region", "EU"))));
        Assert.IsFalse(SubscriptionRouteMatcher.IsMatch(binding, "orders.created", CreateHeaders(("region", "US"))));
        Assert.IsFalse(SubscriptionRouteMatcher.IsMatch(binding, "invoices.created", CreateHeaders(("region", "EU"))));
        Assert.IsFalse(SubscriptionRouteMatcher.IsMatch(binding, null, null));
    }

    [TestMethod]
    public void IsMatch_UnfilteredBinding_AlwaysMatches()
    {
        SubscriptionBinding binding = SubscriptionBinding.CreateUnfiltered(Urn);

        Assert.IsTrue(SubscriptionRouteMatcher.IsMatch(binding, null, null));
        Assert.IsTrue(SubscriptionRouteMatcher.IsMatch(binding, "orders.eu", CreateHeaders(("region", "EU"))));
    }

    [TestMethod]
    public void ResolveEffectiveRoutingKey_FallsBackFromExplicitToEnvelopeToHeader()
    {
        MessageEnvelope envelope = CreateEnvelope("envelope.key") with
        {
            Headers = CreateHeaders((ServiceBrokerHeaders.RoutingKey, "header.key")),
        };

        Assert.AreEqual("explicit.key", SubscriptionRouteMatcher.ResolveEffectiveRoutingKey("explicit.key", envelope));
        Assert.AreEqual("envelope.key", SubscriptionRouteMatcher.ResolveEffectiveRoutingKey("", envelope));
        Assert.AreEqual("header.key", SubscriptionRouteMatcher.ResolveEffectiveRoutingKey(null, envelope with { RoutingKey = "" }));
        Assert.AreEqual(
            "header.key",
            SubscriptionRouteMatcher.ResolveEffectiveRoutingKey(
                null,
                envelope with { RoutingKey = null, Headers = new Dictionary<string, string> { ["SB-Routing-Key"] = "header.key" } }));
        Assert.IsNull(SubscriptionRouteMatcher.ResolveEffectiveRoutingKey(null, CreateEnvelope(null)));
        Assert.IsNull(SubscriptionRouteMatcher.ResolveEffectiveRoutingKey(null, null));
    }

    [TestMethod]
    [DoNotParallelize]
    public void IsMatch_ThousandBindingsHundredPublishes_IsFastAndAllocationFree()
    {
        const int bindingCount = 1_000;
        const int publishCount = 100;
        const int maxMeasuredRounds = 20;

        // Takes about 10 ms on an idle machine; the limit only guards against gross regressions.
        var limit = TimeSpan.FromMilliseconds(250);

        SubscriptionBinding[] bindings = [.. Enumerable.Range(0, bindingCount).Select(CreateMixedBinding)];
        string[] routingKeys = [.. Enumerable.Range(0, publishCount).Select(static i => $"orders.r{i % 10}.created.v{i % 3}")];
        Dictionary<string, string> headers = CreateHeaders(("region", "EU"), ("tier", "gold"), ("x-tenant", "acme"));

        int expectedMatches = CountMatches(bindings, routingKeys, headers);
        for (int i = 0; i < 30; i++)
        {
            _ = CountMatches(bindings, routingKeys, headers);
        }

        // Preemption on a busy machine can only slow a round down, so the fastest round reflects the matcher's real cost.
        TimeSpan fastest = TimeSpan.MaxValue;
        long fewestAllocatedBytes = long.MaxValue;
        for (int round = 0; round < maxMeasuredRounds; round++)
        {
            long allocatedBefore = GC.GetAllocatedBytesForCurrentThread();
            long startedAt = Stopwatch.GetTimestamp();
            int matches = CountMatches(bindings, routingKeys, headers);
            TimeSpan elapsed = Stopwatch.GetElapsedTime(startedAt);
            fewestAllocatedBytes = Math.Min(fewestAllocatedBytes, GC.GetAllocatedBytesForCurrentThread() - allocatedBefore);

            Assert.AreEqual(expectedMatches, matches);
            fastest = elapsed < fastest ? elapsed : fastest;
        }

        TestContext.WriteLine($"Fastest round: {fastest.TotalMilliseconds:F2} ms, {expectedMatches} matches, {fewestAllocatedBytes} bytes.");
        Assert.IsGreaterThan(0, expectedMatches);
        Assert.IsLessThan(limit, fastest);
        Assert.AreEqual(0L, fewestAllocatedBytes);
    }

    [TestMethod]
    [DoNotParallelize]
    public void IsTopicMatch_AdversarialPatterns_CompleteInBoundedTime()
    {
        // Backtracking over every '#' would need an exponential number of steps for these 64-segment patterns.
        string alternating = string.Join('.', Enumerable.Repeat("#.a", 32));
        SubscriptionBinding[] bindings =
        [
            SubscriptionBinding.Create(Urn, alternating),
            SubscriptionBinding.Create(Urn, $"{string.Join('.', Enumerable.Repeat("#.*", 31))}.#.b"),
            SubscriptionBinding.Create(Urn, $"#.{RepeatSegments("a", 32)}.b"),
        ];
        string matchingKey = RepeatSegments("a", 64);
        string mismatchingKey = $"{RepeatSegments("a", 63)}.c";

        Assert.AreEqual("#", RoutingKeyValidator.ValidateAndNormalizePattern(RepeatSegments("#", 64)));
        Assert.IsTrue(SubscriptionRouteMatcher.IsMatch(bindings[0], matchingKey, null));

        long startedAt = Stopwatch.GetTimestamp();
        for (int i = 0; i < 1_000; i++)
        {
            foreach (SubscriptionBinding binding in bindings)
            {
                Assert.IsFalse(SubscriptionRouteMatcher.IsMatch(binding, mismatchingKey, null));
            }
        }

        TimeSpan elapsed = Stopwatch.GetElapsedTime(startedAt);
        TestContext.WriteLine($"{elapsed.TotalMicroseconds / 3_000:F2} us per adversarial match.");
        Assert.IsLessThan(TimeSpan.FromSeconds(5), elapsed);
    }

    [TestMethod]
    public void Serializer_RoutingKey_RoundTripsInPropertyAndHeader()
    {
        var serializer = new SystemTextJsonMessageSerializer();

        ReadOnlyMemory<byte> bytes = serializer.SerializeEnvelope(CreateEnvelope("orders.eu.created"));

        JsonNode json = JsonNode.Parse(bytes.Span)!;
        Assert.AreEqual("orders.eu.created", (string?)json["routingKey"]);
        Assert.AreEqual("orders.eu.created", (string?)json["headers"]![ServiceBrokerHeaders.RoutingKey]);

        MessageEnvelope roundTripped = serializer.DeserializeEnvelope(bytes);
        Assert.AreEqual("orders.eu.created", roundTripped.RoutingKey);
        Assert.AreEqual("orders.eu.created", roundTripped.Headers[ServiceBrokerHeaders.RoutingKey]);
    }

    [TestMethod]
    [DataRow(null)]
    [DataRow("")]
    public void Serializer_WithoutRoutingKey_KeepsLegacyWireFormat(string? routingKey)
    {
        var serializer = new SystemTextJsonMessageSerializer();

        ReadOnlyMemory<byte> bytes = serializer.SerializeEnvelope(CreateEnvelope(routingKey));

        string json = Encoding.UTF8.GetString(bytes.Span);
        Assert.DoesNotContain("routingKey", json);
        Assert.DoesNotContain(ServiceBrokerHeaders.RoutingKey, json);
        Assert.IsNull(serializer.DeserializeEnvelope(bytes).RoutingKey);
    }

    [TestMethod]
    public void Serializer_InvalidRoutingKey_Throws()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        MessageEnvelope invalid = CreateEnvelope(null) with { RoutingKey = "orders.*" };
        JsonNode json = JsonNode.Parse(serializer.SerializeEnvelope(CreateEnvelope("orders.eu")).Span)!;
        json["routingKey"] = "orders..eu";
        byte[] invalidBytes = Encoding.UTF8.GetBytes(json.ToJsonString());

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => CreateEnvelope("orders.*"));
        MessageSerializationException exception =
            Assert.ThrowsExactly<MessageSerializationException>(() => serializer.SerializeEnvelope(invalid));
        Assert.IsInstanceOfType<ServiceBrokerConfigurationException>(exception.InnerException);
        Assert.ThrowsExactly<MessageSerializationException>(() => serializer.DeserializeEnvelope(invalidBytes));
    }

    private static MessageEnvelope CreateEnvelope(string? routingKey) =>
        new SystemTextJsonMessageSerializer().CreateEnvelope(
            new RoutedOrder("ORD-1"),
            new MessageTypeRegistry(),
            sourceService: "checkout-api",
            context: new SendContext { RoutingKey = routingKey });

    private static Dictionary<string, string> CreateHeaders(params (string Key, string Value)[] entries) =>
        entries.ToDictionary(static e => e.Key, static e => e.Value, StringComparer.OrdinalIgnoreCase);

    private static SubscriptionBinding CreateMixedBinding(int index) => (index % 5) switch
    {
        0 => SubscriptionBinding.Create(Urn, $"orders.r{index % 10}.*.v1"),
        1 => SubscriptionBinding.Create(Urn, $"orders.r{index % 10}.#"),
        2 => SubscriptionBinding.Create(Urn, $"#.created.v{index % 3}"),
        3 => SubscriptionBinding.Create(Urn, "orders.#.v2", CreateHeaders(("region", "EU"), ("tier", $"t{index}"))),
        _ => SubscriptionBinding.Create(Urn, null, CreateHeaders(("missing", "x"), ("tier", "gold")), HeaderMatchMode.Any),
    };

    private static int CountMatches(
        SubscriptionBinding[] bindings,
        string[] routingKeys,
        Dictionary<string, string> headers)
    {
        int matches = 0;
        foreach (string routingKey in routingKeys)
        {
            foreach (SubscriptionBinding binding in bindings)
            {
                if (SubscriptionRouteMatcher.IsMatch(binding, routingKey, headers))
                {
                    matches++;
                }
            }
        }

        return matches;
    }

    private static IEnumerable<string[]> EnumerateSequences(string[] alphabet, int maxLength)
    {
        IEnumerable<string[]> current = [[]];
        for (int length = 1; length <= maxLength; length++)
        {
            current = [.. current.SelectMany(prefix => alphabet.Select(segment => (string[])[.. prefix, segment]))];
            foreach (string[] sequence in current)
            {
                yield return sequence;
            }
        }
    }

    private static bool MatchesByDefinition(ReadOnlySpan<string> pattern, ReadOnlySpan<string> key)
    {
        if (pattern.IsEmpty)
        {
            return key.IsEmpty;
        }

        if (pattern[0] == "#")
        {
            return MatchesByDefinition(pattern[1..], key) || (!key.IsEmpty && MatchesByDefinition(pattern, key[1..]));
        }

        return !key.IsEmpty && (pattern[0] == "*" || pattern[0] == key[0]) && MatchesByDefinition(pattern[1..], key[1..]);
    }

    private static string RepeatSegments(string segment, int count) => string.Join('.', Enumerable.Repeat(segment, count));

    private sealed record RoutedOrder(string OrderId);
}
