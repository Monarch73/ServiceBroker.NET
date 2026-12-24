namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Pure iterative linear-time wildcard matcher supporting <c>*</c> (zero or more characters)
/// and <c>?</c> (exactly one character) over <see cref="ReadOnlySpan{T}"/> with zero regex or ReDoS risk.
/// </summary>
internal static class GlobPatternMatcher
{
    /// <summary>
    /// Evaluates whether <paramref name="value"/> matches <paramref name="pattern"/> using the specified <paramref name="comparison"/>.
    /// </summary>
    public static bool IsMatch(ReadOnlySpan<char> pattern, ReadOnlySpan<char> value, StringComparison comparison)
    {
        int patternIndex = 0;
        int valueIndex = 0;
        int starIndex = -1;
        int matchIndex = 0;

        while (valueIndex < value.Length)
        {
            if (patternIndex < pattern.Length
                && (pattern[patternIndex] == '?'
                    || pattern.Slice(patternIndex, 1).Equals(value.Slice(valueIndex, 1), comparison)))
            {
                patternIndex++;
                valueIndex++;
            }
            else if (patternIndex < pattern.Length && pattern[patternIndex] == '*')
            {
                starIndex = patternIndex;
                matchIndex = valueIndex;
                patternIndex++;
            }
            else if (starIndex != -1)
            {
                patternIndex = starIndex + 1;
                matchIndex++;
                valueIndex = matchIndex;
            }
            else
            {
                return false;
            }
        }

        while (patternIndex < pattern.Length && pattern[patternIndex] == '*')
        {
            patternIndex++;
        }

        return patternIndex == pattern.Length;
    }
}
