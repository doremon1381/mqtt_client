using System.Buffers;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace MQTT_Client.Services;

/// <summary>
/// Background service that subscribes to the MQTT status topic
/// and logs incoming status messages from all devices.
/// Topic pattern: devices/+/status/+
/// </summary>
public sealed class StatusSubscriberService : BackgroundService
{
    #region Constants

    private const string StatusTopicFilter = "devices/+/status/+";

    #endregion

    #region Fields

    private readonly MqttClientService _mqttClientService;
    private readonly ILogger<StatusSubscriberService> _logger;

    #endregion

    #region Constructor

    public StatusSubscriberService(
        MqttClientService mqttClientService,
        ILogger<StatusSubscriberService> logger)
    {
        _mqttClientService = mqttClientService;
        _logger = logger;
    }

    #endregion

    #region BackgroundService Overrides

    /// <summary>Connects, subscribes to status topic, and registers the message handler.</summary>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await _mqttClientService.ConnectAsync(stoppingToken);
        await _mqttClientService.SubscribeAsync(StatusTopicFilter, stoppingToken);

        _mqttClientService.Client.ApplicationMessageReceivedAsync += HandleStatusMessageAsync;

        _logger.LogInformation("📡 StatusSubscriberService is running — listening on {Topic}", StatusTopicFilter);

        // Keep the service alive until cancellation is requested
        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    /// <summary>Cleans up the event handler on shutdown.</summary>
    public override Task StopAsync(CancellationToken cancellationToken)
    {
        _mqttClientService.Client.ApplicationMessageReceivedAsync -= HandleStatusMessageAsync;
        _logger.LogInformation("📡 StatusSubscriberService stopped");
        return base.StopAsync(cancellationToken);
    }

    #endregion

    #region Private Methods

    /// <summary>Processes incoming status messages and logs them to console.</summary>
    private Task HandleStatusMessageAsync(MQTTnet.MqttApplicationMessageReceivedEventArgs e)
    {
        var topic = e.ApplicationMessage.Topic;
        var segments = topic.Split('/');

        // Only process status messages
        if (segments.Length < 3 || segments[2] != "status")
            return Task.CompletedTask;

        var hardwareId = segments.Length > 1 ? segments[1] : "unknown";
        var socketIndex = segments.Length > 3 ? segments[3] : "-";
        var payload = e.ApplicationMessage.Payload.IsEmpty
            ? "(empty)"
            : System.Text.Encoding.UTF8.GetString(e.ApplicationMessage.Payload.ToArray());

        var timestamp = DateTime.Now.ToString("HH:mm:ss.fff");
        var originalColor = Console.ForegroundColor;

        Console.ForegroundColor = ConsoleColor.Green;
        Console.WriteLine($"[{timestamp}] 📡 STATUS [{hardwareId}] (socket {socketIndex}): {payload}");
        Console.ForegroundColor = originalColor;

        return Task.CompletedTask;
    }

    #endregion
}
