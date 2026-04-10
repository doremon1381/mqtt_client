using System.Buffers;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace MQTT_Client.Services;

/// <summary>
/// Background service that subscribes to the MQTT heartbeat topic
/// and logs incoming heartbeat messages from all devices.
/// Topic pattern: devices/+/heartbeat/+
/// </summary>
public sealed class HeartbeatSubscriberService : BackgroundService
{
    #region Constants

    private const string HeartbeatTopicFilter = "DEVICES/+/heartbeat/+";

    #endregion

    #region Fields

    private readonly MqttClientService _mqttClientService;
    private readonly ILogger<HeartbeatSubscriberService> _logger;

    #endregion

    #region Constructor

    public HeartbeatSubscriberService(
        MqttClientService mqttClientService,
        ILogger<HeartbeatSubscriberService> logger)
    {
        _mqttClientService = mqttClientService;
        _logger = logger;
    }

    #endregion

    #region BackgroundService Overrides

    /// <summary>Connects, subscribes to heartbeat topic, and registers the message handler.</summary>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await _mqttClientService.ConnectAsync(stoppingToken);
        await _mqttClientService.SubscribeAsync(HeartbeatTopicFilter, stoppingToken);

        _mqttClientService.Client.ApplicationMessageReceivedAsync += HandleHeartbeatMessageAsync;

        _logger.LogInformation("💓 HeartbeatSubscriberService is running — listening on {Topic}", HeartbeatTopicFilter);

        // Keep the service alive until cancellation is requested
        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    /// <summary>Cleans up the event handler on shutdown.</summary>
    public override Task StopAsync(CancellationToken cancellationToken)
    {
        _mqttClientService.Client.ApplicationMessageReceivedAsync -= HandleHeartbeatMessageAsync;
        _logger.LogInformation("💓 HeartbeatSubscriberService stopped");
        return base.StopAsync(cancellationToken);
    }

    #endregion

    #region Private Methods

    /// <summary>Processes incoming heartbeat messages and logs them to console.</summary>
    private Task HandleHeartbeatMessageAsync(MQTTnet.MqttApplicationMessageReceivedEventArgs e)
    {
        var topic = e.ApplicationMessage.Topic;
        var segments = topic.Split('/');

        // Only process heartbeat messages
        if (segments.Length < 3 || segments[2] != "heartbeat")
            return Task.CompletedTask;

        var hardwareId = segments.Length > 1 ? segments[1] : "unknown";
        var socketIndex = segments.Length > 3 ? segments[3] : "-";
        var payload = e.ApplicationMessage.Payload.IsEmpty
            ? "(empty)"
            : System.Text.Encoding.UTF8.GetString(e.ApplicationMessage.Payload.ToArray());

        var timestamp = DateTime.Now.ToString("HH:mm:ss.fff");
        var originalColor = Console.ForegroundColor;

        Console.ForegroundColor = ConsoleColor.Yellow;
        Console.WriteLine($"[{timestamp}] 💓 HEARTBEAT [{hardwareId}] (socket {socketIndex}): {payload}");
        Console.ForegroundColor = originalColor;

        return Task.CompletedTask;
    }

    #endregion
}
