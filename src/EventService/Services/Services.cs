
using System.Collections.Concurrent;
using System.Text.Json;
using Confluent.Kafka;
using EventService.Models;
using Microsoft.Extensions.Options;

namespace EventService.Services;

public interface IEventStore
{
    void Append(ProcessedEvent ev);
    IReadOnlyList<ProcessedEvent> Snapshot(int? limit = null);
}

public class InMemoryEventStore : IEventStore
{
    private readonly ConcurrentQueue<ProcessedEvent> _events = new();

    public void Append(ProcessedEvent ev) => _events.Enqueue(ev);

    public IReadOnlyList<ProcessedEvent> Snapshot(int? limit = null)
    {
        // copy to a list preserving queue order
        var list = _events.ToArray().ToList();
        if (limit.HasValue && limit.Value >= 0)
        {
            var take = Math.Min(limit.Value, list.Count);
            return list.TakeLast(take).ToList();
        }
        return list;
    }
}

public class KafkaOptions
{
    public string BootstrapServers { get; set; } = "localhost:9092";
    public string Topic { get; set; } = "user-events";
    public string GroupId { get; set; } = "event-service-consumer";
    public bool EnableAutoCreateTopic { get; set; } = true;
}

public class KafkaProducer
{
    private readonly IProducer<string, string> _producer;
    private readonly KafkaOptions _options;

    public KafkaProducer(IOptions<KafkaOptions> options)
    {
        _options = options.Value;
        var config = new ProducerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            Acks = Acks.All,
            EnableIdempotence = true
        };
        _producer = new ProducerBuilder<string, string>(config).Build();
    }

    public async Task PublishAsync(UserEvent ev, CancellationToken ct = default)
    {
        var key = ev.UserId;
        var payload = JsonSerializer.Serialize(ev with { Timestamp = ev.Timestamp ?? DateTimeOffset.UtcNow });
        await _producer.ProduceAsync(_options.Topic, new Message<string, string> { Key = key, Value = payload }, ct);
    }
}

public class KafkaConsumerService : BackgroundService
{
    private readonly ILogger<KafkaConsumerService> _logger;
    private readonly IEventStore _store;
    private readonly KafkaOptions _options;
    private IConsumer<string, string>? _consumer;

    public KafkaConsumerService(ILogger<KafkaConsumerService> logger, IEventStore store, IOptions<KafkaOptions> options)
    {
        _logger = logger;
        _store = store;
        _options = options.Value;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            GroupId = _options.GroupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true
        };

        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        _consumer = consumer;
        consumer.Subscribe(_options.Topic);

        _logger.LogInformation("Kafka consumer subscribed to topic {Topic}", _options.Topic);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var cr = consumer.Consume(stoppingToken);
                if (cr is null) continue;

                var ev = System.Text.Json.JsonSerializer.Deserialize<UserEvent>(cr.Message.Value);
                if (ev is null)
                {
                    _logger.LogWarning("Received null/invalid message");
                    continue;
                }

                var processed = new ProcessedEvent(ev, DateTimeOffset.UtcNow);
                _store.Append(processed);
                _logger.LogInformation("Processed event {Type} for user {UserId}", ev.Type, ev.UserId);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error consuming Kafka message");
                await Task.Delay(1000, stoppingToken);
            }
        }

        try
        {
            consumer.Close();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Error closing consumer");
        }
    }
}
