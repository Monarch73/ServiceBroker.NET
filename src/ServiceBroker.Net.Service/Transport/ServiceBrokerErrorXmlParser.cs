using System.Globalization;
using System.Xml;
using System.Xml.Linq;

namespace ServiceBroker.Net.Service.Transport;

/// <summary>
/// Parsed diagnostic payload from a native SQL Server Service Broker
/// <c>http://schemas.microsoft.com/SQL/ServiceBroker/Error</c> system message (<c>FR-012</c>).
/// </summary>
/// <param name="Code">The numeric Service Broker error code (e.g., <c>-8490</c>, <c>-8494</c>, or user error code), if present.</param>
/// <param name="Description">The error description text.</param>
public sealed record ServiceBrokerErrorInfo(int? Code, string Description);

/// <summary>
/// XXE-safe XML parser for SQL Server Service Broker <c>Error</c> system messages (<c>UT-07</c>, <c>NFR-010</c>).
/// </summary>
public static class ServiceBrokerErrorXmlParser
{
    private const int MaxXmlDocumentCharacters = 65_536;

    /// <summary>
    /// Safely parses raw XML bytes (UTF-16LE as written by SQL Server Service Broker, or UTF-8)
    /// into a <see cref="ServiceBrokerErrorInfo"/>, strictly prohibiting DTD/XXE processing.
    /// </summary>
    /// <param name="body">The raw <c>message_body</c> bytes from SQL Server.</param>
    /// <returns>Parsed error code and description.</returns>
    /// <exception cref="MessageSerializationException">Thrown when XML is malformed or contains prohibited DTD/XXE constructs.</exception>
    public static ServiceBrokerErrorInfo Parse(ReadOnlyMemory<byte> body)
    {
        if (body.IsEmpty)
        {
            return new ServiceBrokerErrorInfo(null, "Empty Service Broker error payload.");
        }

        using var stream = new MemoryStream(body.ToArray(), writable: false);
        using XmlReader reader = XmlReader.Create(stream, CreateSafeSettings());
        return ParseFromReader(reader);
    }

    /// <summary>
    /// Safely parses an XML string into a <see cref="ServiceBrokerErrorInfo"/>, strictly prohibiting DTD/XXE processing.
    /// </summary>
    /// <param name="xml">The XML string payload.</param>
    /// <returns>Parsed error code and description.</returns>
    /// <exception cref="MessageSerializationException">Thrown when XML is malformed or contains prohibited DTD/XXE constructs.</exception>
    public static ServiceBrokerErrorInfo Parse(string? xml)
    {
        if (string.IsNullOrWhiteSpace(xml))
        {
            return new ServiceBrokerErrorInfo(null, "Empty Service Broker error payload.");
        }

        using var stringReader = new StringReader(xml);
        using XmlReader reader = XmlReader.Create(stringReader, CreateSafeSettings());
        return ParseFromReader(reader);
    }

    private static XmlReaderSettings CreateSafeSettings() => new()
    {
        DtdProcessing = DtdProcessing.Prohibit,
        XmlResolver = null,
        MaxCharactersFromEntities = 0,
        MaxCharactersInDocument = MaxXmlDocumentCharacters,
        IgnoreComments = true,
        IgnoreProcessingInstructions = true,
    };

    private static ServiceBrokerErrorInfo ParseFromReader(XmlReader reader)
    {
        try
        {
            XDocument doc = XDocument.Load(reader, LoadOptions.None);
            XElement? root = doc.Root;
            if (root is null)
            {
                throw new MessageSerializationException("Service Broker Error XML contained no root element.");
            }

            XElement? codeElement = root.Elements().FirstOrDefault(
                static e => string.Equals(e.Name.LocalName, "Code", StringComparison.OrdinalIgnoreCase));
            XElement? descriptionElement = root.Elements().FirstOrDefault(
                static e => string.Equals(e.Name.LocalName, "Description", StringComparison.OrdinalIgnoreCase));

            int? code = null;
            if (codeElement is not null
                && int.TryParse(codeElement.Value.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out int parsedCode))
            {
                code = parsedCode;
            }

            string description = descriptionElement is not null
                ? descriptionElement.Value.Trim()
                : root.Value.Trim();

            return new ServiceBrokerErrorInfo(code, description);
        }
        catch (XmlException ex)
        {
            throw new MessageSerializationException(
                "Failed to safely parse SQL Server Service Broker Error XML (malformed XML or prohibited DTD/XXE).",
                ex);
        }
    }
}
