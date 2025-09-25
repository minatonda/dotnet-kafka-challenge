
using EventService.Models;
using EventService.Services;
using Microsoft.AspNetCore.Mvc;

namespace EventService.Controllers;

[ApiController]
[Route("events")]
public class EventsController : ControllerBase
{
    private readonly KafkaProducer _producer;
    private readonly IEventStore _store;
    private readonly ILogger<EventsController> _logger;

    public EventsController(KafkaProducer producer, IEventStore store, ILogger<EventsController> logger)
    {
        _producer = producer;
        _store = store;
        _logger = logger;
    }

    [HttpPost]
    public async Task<IActionResult> Post([FromBody] UserEvent body, CancellationToken ct)
    {
        if (!ModelState.IsValid) return BadRequest(ModelState);

        await _producer.PublishAsync(body, ct);
        _logger.LogInformation("Accepted event {Type} from user {UserId}", body.Type, body.UserId);
        return Accepted();
    }

    [HttpGet]
    public IActionResult Get([FromQuery] int? limit = null)
    {
        if (limit is < 0) return BadRequest("limit must be >= 0");
        var items = _store.Snapshot(limit);
        return Ok(items);
    }
}
