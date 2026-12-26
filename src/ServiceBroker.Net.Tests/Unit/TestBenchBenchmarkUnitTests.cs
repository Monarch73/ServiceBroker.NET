using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.TestBench.Models;
using ServiceBroker.Net.TestBench.Services;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for <see cref="BenchmarkPercentileCalculator"/> and <see cref="BenchmarkRunRequest"/> validation.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class TestBenchBenchmarkUnitTests
{
    [TestMethod]
    public void Calculate_EmptySpan_ThrowsArgumentException()
    {
        Assert.ThrowsExactly<ArgumentException>(() => BenchmarkPercentileCalculator.Calculate([]));
    }

    [TestMethod]
    public void Calculate_SingleElement_ReturnsIdenticalRoundedStats()
    {
        double[] samples = [42.1236];

        BenchmarkLatencyStats stats = BenchmarkPercentileCalculator.Calculate(samples);

        Assert.AreEqual(42.124, stats.MinMs);
        Assert.AreEqual(42.124, stats.MaxMs);
        Assert.AreEqual(42.124, stats.MeanMs);
        Assert.AreEqual(42.124, stats.P50Ms);
        Assert.AreEqual(42.124, stats.P95Ms);
        Assert.AreEqual(42.124, stats.P99Ms);
    }

    [TestMethod]
    public void Calculate_UnsortedInput_ComputesStatsWithoutMutatingInput()
    {
        double[] samples = [10.0, 2.0, 8.0, 4.0, 6.0];
        double[] expectedOriginal = [.. samples];

        BenchmarkLatencyStats stats = BenchmarkPercentileCalculator.Calculate(samples);

        CollectionAssert.AreEqual(expectedOriginal, samples);
        Assert.AreEqual(2.0, stats.MinMs);
        Assert.AreEqual(10.0, stats.MaxMs);
        Assert.AreEqual(6.0, stats.MeanMs);
        Assert.AreEqual(6.0, stats.P50Ms);
        Assert.AreEqual(10.0, stats.P95Ms);
        Assert.AreEqual(10.0, stats.P99Ms);
    }

    [TestMethod]
    public void Calculate_SequenceOneToOneHundred_ReturnsExactNearestRankPercentiles()
    {
        double[] samples = Enumerable.Range(1, 100).Select(static i => (double)i).ToArray();

        BenchmarkLatencyStats stats = BenchmarkPercentileCalculator.Calculate(samples);

        Assert.AreEqual(1.0, stats.MinMs);
        Assert.AreEqual(100.0, stats.MaxMs);
        Assert.AreEqual(50.5, stats.MeanMs);
        Assert.AreEqual(50.0, stats.P50Ms);
        Assert.AreEqual(95.0, stats.P95Ms);
        Assert.AreEqual(99.0, stats.P99Ms);
    }

    [TestMethod]
    public void Validate_DefaultRequest_Succeeds()
    {
        var request = new BenchmarkRunRequest();

        request.Validate();

        Assert.AreEqual("bench-orders", request.EndpointName);
        Assert.AreEqual(5_000, request.MessageCount);
        Assert.AreEqual(500, request.WarmupCount);
        Assert.AreEqual(1_024, request.PayloadBytes);
        Assert.AreEqual(8, request.ProducerConcurrency);
        Assert.AreEqual(8, request.ConsumerConcurrency);
        Assert.AreEqual(1, request.SendBatchSize);
        Assert.AreEqual(1, request.ReceiveBatchSize);
        Assert.AreEqual("send", request.Mode);
        Assert.AreEqual(0, request.PartitionKeyCount);
        Assert.AreEqual(180, request.TimeoutSeconds);
        Assert.IsNull(request.ServiceGrpcUrls);
    }

    [TestMethod]
    [DataRow("SEND", "send")]
    [DataRow("  Publish  ", "publish")]
    public void ValidateAndNormalize_ValidCaseInsensitiveModesAndEmptyUrls_UsesFallback(string rawMode, string expectedMode)
    {
        var request = new BenchmarkRunRequest(
            EndpointName: "  Bench-Orders  ",
            Mode: rawMode,
            ServiceGrpcUrls: []);

        (string endpointName, string mode, IReadOnlyList<Uri> urls) =
            request.ValidateAndNormalize("http://localhost:5001");

        Assert.AreEqual("bench-orders", endpointName);
        Assert.AreEqual(expectedMode, mode);
        Assert.HasCount(1, urls);
        Assert.AreEqual(new Uri("http://localhost:5001"), urls[0]);
    }

    [TestMethod]
    public void ValidateAndNormalize_ValidMultipleServiceGrpcUrls_ReturnsParsedUris()
    {
        var request = new BenchmarkRunRequest(
            ServiceGrpcUrls: ["http://broker-1:5001", "https://broker-2:5443"]);

        (_, _, IReadOnlyList<Uri> urls) = request.ValidateAndNormalize("http://localhost:5001");

        Assert.HasCount(2, urls);
        Assert.AreEqual(new Uri("http://broker-1:5001"), urls[0]);
        Assert.AreEqual(new Uri("https://broker-2:5443"), urls[1]);
    }

    [TestMethod]
    [DataRow(99)]
    [DataRow(100_001)]
    public void Validate_InvalidMessageCount_ThrowsConfigurationException(int messageCount)
    {
        var request = new BenchmarkRunRequest(MessageCount: messageCount);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(request.Validate);
    }

    [TestMethod]
    [DataRow(-1)]
    [DataRow(10_001)]
    public void Validate_InvalidWarmupCount_ThrowsConfigurationException(int warmupCount)
    {
        var request = new BenchmarkRunRequest(WarmupCount: warmupCount);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(request.Validate);
    }

    [TestMethod]
    [DataRow(63)]
    [DataRow(65_537)]
    public void Validate_InvalidPayloadBytes_ThrowsConfigurationException(int payloadBytes)
    {
        var request = new BenchmarkRunRequest(PayloadBytes: payloadBytes);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(request.Validate);
    }

    [TestMethod]
    [DataRow(0)]
    [DataRow(33)]
    public void Validate_InvalidProducerConcurrency_ThrowsConfigurationException(int producerConcurrency)
    {
        var request = new BenchmarkRunRequest(ProducerConcurrency: producerConcurrency);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(request.Validate);
    }

    [TestMethod]
    [DataRow(0)]
    [DataRow(33)]
    public void Validate_InvalidConsumerConcurrency_ThrowsConfigurationException(int consumerConcurrency)
    {
        var request = new BenchmarkRunRequest(ConsumerConcurrency: consumerConcurrency);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(request.Validate);
    }

    [TestMethod]
    [DataRow(0)]
    [DataRow(101)]
    public void Validate_InvalidSendBatchSize_ThrowsConfigurationException(int sendBatchSize)
    {
        var request = new BenchmarkRunRequest(SendBatchSize: sendBatchSize);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(request.Validate);
    }

    [TestMethod]
    [DataRow(0)]
    [DataRow(101)]
    public void Validate_InvalidReceiveBatchSize_ThrowsConfigurationException(int receiveBatchSize)
    {
        var request = new BenchmarkRunRequest(ReceiveBatchSize: receiveBatchSize);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(request.Validate);
    }

    [TestMethod]
    [DataRow(-1)]
    [DataRow(10_001)]
    public void Validate_InvalidPartitionKeyCount_ThrowsConfigurationException(int partitionKeyCount)
    {
        var request = new BenchmarkRunRequest(PartitionKeyCount: partitionKeyCount);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(request.Validate);
    }

    [TestMethod]
    [DataRow(9)]
    [DataRow(601)]
    public void Validate_InvalidTimeoutSeconds_ThrowsConfigurationException(int timeoutSeconds)
    {
        var request = new BenchmarkRunRequest(TimeoutSeconds: timeoutSeconds);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(request.Validate);
    }

    [TestMethod]
    [DataRow("")]
    [DataRow("   ")]
    [DataRow("request")]
    [DataRow("send-batch")]
    public void Validate_InvalidMode_ThrowsConfigurationException(string mode)
    {
        var request = new BenchmarkRunRequest(Mode: mode);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(request.Validate);
    }

    [TestMethod]
    [DataRow("")]
    [DataRow("   ")]
    [DataRow("bad endpoint!")]
    [DataRow("-starts-with-dash")]
    public void Validate_InvalidEndpointName_ThrowsConfigurationException(string endpointName)
    {
        var request = new BenchmarkRunRequest(EndpointName: endpointName);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(request.Validate);
    }

    [TestMethod]
    public void Validate_InvalidServiceGrpcUrls_ThrowsConfigurationException()
    {
        string[] tooMany = Enumerable.Range(1, 9).Select(static i => $"http://broker-{i}:5001").ToArray();
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            new BenchmarkRunRequest(ServiceGrpcUrls: tooMany).Validate);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            new BenchmarkRunRequest(ServiceGrpcUrls: [""]).Validate);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            new BenchmarkRunRequest(ServiceGrpcUrls: ["/relative/path"]).Validate);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            new BenchmarkRunRequest(ServiceGrpcUrls: ["tcp://broker:5001"]).Validate);
    }
}
