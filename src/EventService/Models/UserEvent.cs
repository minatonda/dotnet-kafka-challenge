
using System.ComponentModel.DataAnnotations;
using System.Text.Json.Serialization;

namespace EventService.Models;

public record UserEvent
{
    [Required]
    public string UserId { get; init; } = default!;

    [Required]
    [RegularExpression("login|logout|purchase", ErrorMessage = "type must be one of: login, logout, purchase")]
    public string Type { get; init; } = default!;

    /// <summary>
    /// ISO-8601 timestamp. Optional; defaults to server time.
    /// </summary>
    public DateTimeOffset? Timestamp { get; init; }

    /// <summary>
    /// Optional payload
    /// </summary>
    public Dictionary<string, object>? Data { get; init; }
}

public record ProcessedEvent(UserEvent Event, DateTimeOffset ProcessedAt);
