using Microsoft.Extensions.Logging;
using MQTTnet;

namespace MQTT_Client.Services;

/// <summary>
/// Singleton service responsible for managing the shared MQTT client connection.
/// Provides connect, subscribe, and disconnect capabilities to downstream services.
/// </summary>
public sealed class MqttClientService : IAsyncDisposable
{
    #region Fields

    private readonly IMqttClient _client;
    private readonly MqttClientOptions _options;
    private readonly ILogger<MqttClientService> _logger;

    #endregion

    #region Constructor

    public MqttClientService(ILogger<MqttClientService> logger)
    {
        _logger = logger;

        var factory = new MqttClientFactory();
        _client = factory.CreateMqttClient();

        _options = new MqttClientOptionsBuilder()
            .WithClientId("mqtt-client-subscriber")
            .WithTcpServer("103.216.117.71", 2003)
            .WithCredentials("admin", "eRJnNu43_-e_nlSTT-JQtw")
            .WithCleanStart(false)
            .WithSessionExpiryInterval(3600)
            .WithKeepAlivePeriod(TimeSpan.FromSeconds(30))
            .Build();
    }

    #endregion

    #region Public Properties

    /// <summary>Gets the underlying MQTT client for event subscription.</summary>
    public IMqttClient Client => _client;

    #endregion

    #region Public Methods

    /// <summary>Connects to the MQTT broker.</summary>
    public async Task ConnectAsync(CancellationToken cancellationToken = default)
    {
        if (_client.IsConnected)
        {
            _logger.LogInformation("[MQTT] Client already connected");
            return;
        }

        await _client.ConnectAsync(_options, cancellationToken);
        _logger.LogInformation("[MQTT] Connected to broker at 127.0.0.1:1883");
    }

    /// <summary>Subscribes to the given topic filter.</summary>
    public async Task SubscribeAsync(string topicFilter, CancellationToken cancellationToken = default)
    {
        var subscribeOptions = new MqttTopicFilterBuilder()
            .WithTopic(topicFilter)
            .WithQualityOfServiceLevel(MQTTnet.Protocol.MqttQualityOfServiceLevel.AtMostOnce)
            .Build();

        await _client.SubscribeAsync(subscribeOptions, cancellationToken);
        _logger.LogInformation("[MQTT] Subscribed to {Topic}", topicFilter);
    }

    /// <summary>Publishes a message to the given topic.</summary>
    public async Task PublishAsync(string topic, string payload, CancellationToken cancellationToken = default)
    {
        var message = new MqttApplicationMessageBuilder()
            .WithTopic(topic)
            .WithPayload(payload)
            .WithQualityOfServiceLevel(MQTTnet.Protocol.MqttQualityOfServiceLevel.AtMostOnce)
            .Build();

        await _client.PublishAsync(message, cancellationToken);
        _logger.LogDebug("[MQTT] Published to {Topic}", topic);
    }

    /// <summary>Disconnects from the MQTT broker.</summary>
    public async Task DisconnectAsync()
    {
        if (_client.IsConnected)
        {
            await _client.DisconnectAsync();
            _logger.LogInformation("[MQTT] Disconnected from broker");
        }
    }

    #endregion

    #region IAsyncDisposable

    /// <summary>Disposes the underlying MQTT client.</summary>
    public async ValueTask DisposeAsync()
    {
        await DisconnectAsync();
        _client.Dispose();
    }

    #endregion
}
