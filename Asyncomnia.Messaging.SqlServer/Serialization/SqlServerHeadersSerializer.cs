using System.Collections.ObjectModel;
using System.Text.Json;

namespace Asyncomnia.Messaging.SqlServer.Serialization;

internal static class SqlServerHeadersSerializer
{
    public static IReadOnlyDictionary<string, string> DeserializeHeaders(string? headersJson)
    {
        if (string.IsNullOrWhiteSpace(headersJson))
        {
            return ReadOnlyDictionary<string, string>.Empty;
        }

        var headers = JsonSerializer.Deserialize<Dictionary<string, string>>(headersJson)
            ?? throw new InvalidOperationException("Cannot deserialize message headers");

        return new Dictionary<string, string>(headers, StringComparer.Ordinal);
    }

    public static string? SerializeHeaders(IReadOnlyDictionary<string, string> headers)
    {
        if (headers is null || headers.Count is 0)
        {
            return null;
        }

        return JsonSerializer.Serialize(headers);
    }
}
