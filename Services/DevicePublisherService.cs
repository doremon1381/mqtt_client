using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using System.Text.Json;

namespace MQTT_Client.Services;

/// <summary>
/// Background service that presents an interactive console menu for
/// choosing which MQTT topic to publish to before sending a message.
/// </summary>
public sealed class DevicePublisherService : BackgroundService
{
    #region Constants

    private const string DeviceId = "F4CFA2D9F464";
    //private const string DeviceId = "CP-TH-002-D01";
    private const int SocketCount = 2; // socket_index 0 and 1

    #endregion

    #region Fields

    private readonly MqttClientService _mqttClientService;
    private readonly ChargingSessionSimulatorService _chargingSimulator;
    private readonly ILogger<DevicePublisherService> _logger;

    #endregion

    #region Constructor

    public DevicePublisherService(
        MqttClientService mqttClientService,
        ChargingSessionSimulatorService chargingSimulator,
        ILogger<DevicePublisherService> logger)
    {
        _mqttClientService = mqttClientService;
        _chargingSimulator = chargingSimulator;
        _logger = logger;
    }

    #endregion

    #region BackgroundService Overrides

    /// <summary>Connects to the broker and enters the interactive publish loop.</summary>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await _mqttClientService.ConnectAsync(stoppingToken);
        _logger.LogInformation("📤 DevicePublisherService started — publishing for {DeviceId}", DeviceId);

        // Give the host a moment to finish startup logs before showing the menu
        await Task.Delay(500, stoppingToken);

        while (!stoppingToken.IsCancellationRequested)
        {
            PrintMenu();

            var key = await ReadKeyAsync(stoppingToken);
            if (key == null) break;

            switch (key.Value.KeyChar)
            {
                case '1':
                    await PublishHeartbeatAsync(ct: stoppingToken);
                    Console.ForegroundColor = ConsoleColor.Green;
                    Console.WriteLine("  ✅ Heartbeat published");
                    Console.ResetColor();
                    break;

                case '2':
                    await ChooseSocketAndPublishAsync(PublishTelemetryAsync, "Telemetry", stoppingToken);
                    break;

                case '3':
                    await PublishCustomTopicAsync(stoppingToken);
                    break;

                case '4':
                    await RunAutoPublishLoopAsync(stoppingToken);
                    break;

                case '5':
                    await RunAutoPublishTelemetryLoopAsync(stoppingToken);
                    break;

                case '6':
                    await _chargingSimulator.RunSimulationAsync(stoppingToken);
                    break;

                case '0':
                    Console.WriteLine("\n👋 Exiting publisher...");
                    return;

                default:
                    Console.ForegroundColor = ConsoleColor.Red;
                    Console.WriteLine("  ❌ Invalid option. Try again.");
                    Console.ResetColor();
                    break;
            }
        }
    }

    /// <summary>Logs shutdown.</summary>
    public override Task StopAsync(CancellationToken cancellationToken)
    {
        _logger.LogInformation("📤 DevicePublisherService stopped");
        return base.StopAsync(cancellationToken);
    }

    #endregion

    #region Menu UI

    /// <summary>Prints the interactive topic selection menu.</summary>
    private static void PrintMenu()
    {
        Console.WriteLine();
        Console.ForegroundColor = ConsoleColor.Cyan;
        Console.WriteLine("╔══════════════════════════════════════════╗");
        Console.WriteLine("║       📡 MQTT Publisher — Topic Menu     ║");
        Console.WriteLine("╠══════════════════════════════════════════╣");
        Console.WriteLine("║  1 │ Heartbeat                           ║");
        Console.WriteLine("║  2 │ Telemetry                           ║");
        Console.WriteLine("║  3 │ Custom Topic                        ║");
        Console.WriteLine("║  4 │ Auto-publish loop (heartbeat 2s)    ║");
        Console.WriteLine("║  5 │ Auto-publish loop (telemetry 2s)    ║");
        Console.WriteLine("║  6 │ 🔌 Charging session simulation      ║");
        Console.WriteLine("║  0 │ Exit                                ║");
        Console.WriteLine("╚══════════════════════════════════════════╝");
        Console.ResetColor();
        Console.Write("  ➜ Choose an option: ");
    }

    /// <summary>Prompts the user to select a socket index (0 or 1).</summary>
    private static int? PromptSocketIndex()
    {
        Console.Write($"  ➜ Enter socket index (0–{SocketCount - 1}): ");
        var input = Console.ReadLine()?.Trim();

        if (int.TryParse(input, out var idx) && idx >= 0 && idx < SocketCount)
            return idx;

        Console.ForegroundColor = ConsoleColor.Red;
        Console.WriteLine($"  ❌ Invalid socket index. Must be 0–{SocketCount - 1}.");
        Console.ResetColor();
        return null;
    }

    /// <summary>Reads a key press asynchronously to avoid blocking the host thread.</summary>
    private static async Task<ConsoleKeyInfo?> ReadKeyAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            if (Console.KeyAvailable)
            {
                var key = Console.ReadKey(intercept: true);
                Console.WriteLine(key.KeyChar); // echo selection
                return key;
            }

            await Task.Delay(100, ct);
        }

        return null;
    }

    #endregion

    #region Publishing Orchestration

    /// <summary>Prompts socket selection then calls the specified publish method.</summary>
    private async Task ChooseSocketAndPublishAsync(
        Func<int, CancellationToken, Task> publishFunc,
        string label,
        CancellationToken ct)
    {
        var socketIndex = PromptSocketIndex();
        if (socketIndex == null) return;

        await publishFunc(socketIndex.Value, ct);
        Console.ForegroundColor = ConsoleColor.Green;
        Console.WriteLine($"  ✅ {label} published on socket {socketIndex.Value}");
        Console.ResetColor();
    }

    /// <summary>Publishes a user-supplied payload to a custom topic.</summary>
    private async Task PublishCustomTopicAsync(CancellationToken ct)
    {
        Console.Write("  ➜ Enter full topic (e.g. device/CP-TH-001-D01/heartbeat/0): ");
        var topic = Console.ReadLine()?.Trim();
        if (string.IsNullOrEmpty(topic))
        {
            Console.ForegroundColor = ConsoleColor.Red;
            Console.WriteLine("  ❌ Topic cannot be empty.");
            Console.ResetColor();
            return;
        }

        Console.Write("  ➜ Enter JSON payload: ");
        var payload = Console.ReadLine()?.Trim();
        if (string.IsNullOrEmpty(payload))
        {
            Console.ForegroundColor = ConsoleColor.Red;
            Console.WriteLine("  ❌ Payload cannot be empty.");
            Console.ResetColor();
            return;
        }

        await _mqttClientService.PublishAsync(topic, payload, ct);

        Console.ForegroundColor = ConsoleColor.Green;
        Console.WriteLine($"  ✅ Published to {topic}");
        Console.ResetColor();
        _logger.LogInformation("📤 Published custom message → {Topic}", topic);
    }

    /// <summary>
    /// Runs a continuous heartbeat auto-publish loop (original behavior).
    /// Press any key to stop and return to the menu.
    /// </summary>
    private async Task RunAutoPublishLoopAsync(CancellationToken ct)
    {
        Console.ForegroundColor = ConsoleColor.Yellow;
        Console.WriteLine("  ⏳ Auto-publishing heartbeats every 2s. Press any key to stop...");
        Console.ResetColor();

        while (!ct.IsCancellationRequested)
        {
            await PublishHeartbeatAsync(ct);

            // Wait 2s but break early if user presses a key
            var elapsed = 0;
            while (elapsed < 2000 && !ct.IsCancellationRequested)
            {
                if (Console.KeyAvailable)
                {
                    Console.ReadKey(intercept: true);
                    Console.ForegroundColor = ConsoleColor.Yellow;
                    Console.WriteLine("\n  ⏹ Auto-publish stopped.");
                    Console.ResetColor();
                    return;
                }

                await Task.Delay(100, ct);
                elapsed += 100;
            }
        }
    }

    /// <summary>
    /// Runs a continuous telemetry auto-publish loop.
    /// Press any key to stop and return to the menu.
    /// </summary>
    private async Task RunAutoPublishTelemetryLoopAsync(CancellationToken ct)
    {
        Console.ForegroundColor = ConsoleColor.Yellow;
        Console.WriteLine("  ⏳ Auto-publishing telemetry every 2s. Press any key to stop...");
        Console.ResetColor();

        while (!ct.IsCancellationRequested)
        {
            for (var socketIndex = 1; socketIndex <= SocketCount; socketIndex++)
            {
                await PublishTelemetryAsync(socketIndex, ct);
            }

            // Wait 2s but break early if user presses a key
            var elapsed = 0;
            while (elapsed < 2000 && !ct.IsCancellationRequested)
            {
                if (Console.KeyAvailable)
                {
                    Console.ReadKey(intercept: true);
                    Console.ForegroundColor = ConsoleColor.Yellow;
                    Console.WriteLine("\n  ⏹ Auto-publish stopped.");
                    Console.ResetColor();
                    return;
                }

                await Task.Delay(100, ct);
                elapsed += 100;
            }
        }
    }

    #endregion

    #region Publish Methods

    /// <summary>Publishes a heartbeat message containing all socket statuses.</summary>
    private async Task PublishHeartbeatAsync(CancellationToken ct)
    {
        var topic = $"DEVICES/{DeviceId}/heartbeat/0";
        //var hardwareId = $"MASTER_{GetMacAddress().Replace(":", "")}";
        var payload = new
        {
            @event = "HEARTBEAT",
            hardwareId = DeviceId,
            status = "AVAILABLE",
            uptimeSecs = Environment.TickCount64 / 1000,
            sockets = Enumerable.Range(1, SocketCount).Select(i => new
            {
                socketIndex = i,
                alive = true,
                isCharging = false,
                voltage = 0.00,
                ampe = 0.00,
                power = 0.00
            }).ToArray()
        };

        var json = JsonSerializer.Serialize(payload);
        await _mqttClientService.PublishAsync(topic, json, ct);

        Console.WriteLine($"  💓 Published heartbeat → {topic}");
        _logger.LogInformation("💓 Published heartbeat → {Topic}", topic);
    }

    /// <summary>Publishes a telemetry message for the given socket index.</summary>
    private async Task PublishTelemetryAsync(int socketIndex, CancellationToken ct)
    {
        var topic = $"DEVICES/{DeviceId}/telemetry";
        var payload = new
        {
            hardwareId = DeviceId,
            socketIndex,
            socketId = GetMacAddress(),
            sessionId = "ss_fdkfjadkhfkfhshfksafh",
            energyKwh = Math.Round(Random.Shared.NextDouble() * 50, 3),
            uptimeSecs = Environment.TickCount64 / 1000,
            voltage = Math.Round(220.0 + Random.Shared.NextDouble() * 10 - 5, 1),
            ampe = 0.00,
        };

        var json = JsonSerializer.Serialize(payload);
        await _mqttClientService.PublishAsync(topic, json, ct);

        Console.WriteLine($"  📊 Published telemetry → {topic}");
        _logger.LogInformation("📊 Published telemetry → {Topic}", topic);
    }

    #endregion

    #region Network Helpers

    /// <summary>Gets the MAC address of the first active network interface.</summary>
    private static string GetMacAddress()
    {
        var rawMac = NetworkInterface
            .GetAllNetworkInterfaces()
            .Where(nic => nic.OperationalStatus == OperationalStatus.Up &&
                          nic.NetworkInterfaceType != NetworkInterfaceType.Loopback)
            .Select(nic => nic.GetPhysicalAddress().ToString())
            .FirstOrDefault(address => !string.IsNullOrEmpty(address)) ?? "";

        return string.Join(":", Enumerable.Range(0, 6).Select(i => rawMac.Substring(i * 2, 2)));
    }

    /// <summary>Gets the local IPv4 address of this machine.</summary>
    private static string GetLocalIPv4Address()
    {
        if (!NetworkInterface.GetIsNetworkAvailable())
            throw new Exception("No network connection is available.");

        var host = Dns.GetHostEntry(Dns.GetHostName());
        foreach (var ip in host.AddressList)
        {
            if (ip.AddressFamily == AddressFamily.InterNetwork)
                return ip.ToString();
        }

        throw new Exception("No IPv4 address found for this machine.");
    }

    #endregion
}
