using Microsoft.Extensions.Logging;
using System.Buffers;
using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;

namespace MQTT_Client.Services;

/// <summary>
/// Simulates a real device charging session lifecycle:
/// Heartbeat → CMD received → Session Start → Telemetry → Session Stop → Reset.
/// Supports independent sessions on socket 1 and socket 2.
/// </summary>
public sealed class ChargingSessionSimulatorService
{
    #region Constants

    private const string DeviceId = "F4CFA2D9F464";
    private const int SocketCount = 2;
    private const int HeartbeatIntervalMs = 5000;
    private const int TelemetryIntervalMs = 5000;

    #endregion

    #region Nested Types

    /// <summary>Tracks per-socket charging session state.</summary>
    private sealed class SocketSession
    {
        public bool IsCharging { get; set; }
        public string SessionId { get; set; } = string.Empty;
        public double MaxEnergyKwh { get; set; }
        public int MaxUptimeSecs { get; set; }
        public int CurrentUptimeSecs { get; set; }
        public double CurrentEnergyKwh { get; set; }
    }

    #endregion

    #region Fields

    private readonly MqttClientService _mqtt;
    private readonly ILogger<ChargingSessionSimulatorService> _logger;
    private readonly ConcurrentDictionary<int, SocketSession> _sessions = new();

    /// <summary>Signals the heartbeat loop to pause/resume.</summary>
    private volatile bool _heartbeatPaused;

    /// <summary>Global uptime counter for the device (seconds since simulation start).</summary>
    private long _deviceUptimeSecs;

    #endregion

    #region Constructor

    public ChargingSessionSimulatorService(
        MqttClientService mqtt,
        ILogger<ChargingSessionSimulatorService> logger)
    {
        _mqtt = mqtt;
        _logger = logger;

        // Initialize both sockets as idle
        _sessions[0] = new SocketSession();
        _sessions[1] = new SocketSession();
    }

    #endregion

    #region Public Methods

    /// <summary>
    /// Runs the full charging simulation until the user presses any key.
    /// Subscribes to the cmd topic, starts heartbeat, and handles session lifecycle.
    /// </summary>
    public async Task RunSimulationAsync(CancellationToken ct)
    {
        PrintSimulationBanner();
        ResetAllSessions();
        _deviceUptimeSecs = 0;

        var cmdTopic = $"DEVICES/{DeviceId}/cmd";

        // Subscribe to incoming commands
        await _mqtt.SubscribeAsync(cmdTopic, ct);
        _mqtt.Client.ApplicationMessageReceivedAsync += HandleCommandMessageAsync;

        _logger.LogInformation("🔌 Simulation started — subscribed to {Topic}", cmdTopic);

        try
        {
            await RunMainLoopAsync(ct);
        }
        finally
        {
            // Cleanup: unregister handler
            _mqtt.Client.ApplicationMessageReceivedAsync -= HandleCommandMessageAsync;
            ResetAllSessions();

            Console.ForegroundColor = ConsoleColor.Yellow;
            Console.WriteLine("\n  ⏹ Charging simulation stopped.");
            Console.ResetColor();
        }
    }

    #endregion

    #region Main Loop

    /// <summary>
    /// Main simulation loop: publishes heartbeats when idle, checks for key press to exit.
    /// Telemetry loops run as background tasks per-socket when sessions are active.
    /// </summary>
    private async Task RunMainLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            // ── Heartbeat (only when no socket is charging) ──
            if (!_heartbeatPaused)
            {
                await PublishHeartbeatAsync(ct);
            }

            // ── Wait 5s, but break early on key press ──
            var elapsed = 0;
            while (elapsed < HeartbeatIntervalMs && !ct.IsCancellationRequested)
            {
                if (Console.KeyAvailable)
                {
                    Console.ReadKey(intercept: true);
                    return; // Exit simulation
                }

                await Task.Delay(100, ct);
                elapsed += 100;
            }

            _deviceUptimeSecs += HeartbeatIntervalMs / 1000;
        }
    }

    #endregion

    #region Command Handling

    /// <summary>
    /// Handles incoming messages on DEVICES/{hwId}/cmd.
    /// Parses SESSION_START commands and initiates charging on the specified socket.
    /// </summary>
    private Task HandleCommandMessageAsync(MQTTnet.MqttApplicationMessageReceivedEventArgs e)
    {
        var topic = e.ApplicationMessage.Topic;
        var expectedCmdTopic = $"DEVICES/{DeviceId}/cmd";

        if (!string.Equals(topic, expectedCmdTopic, StringComparison.OrdinalIgnoreCase))
            return Task.CompletedTask;

        var payloadBytes = e.ApplicationMessage.Payload;
        if (payloadBytes.IsEmpty) return Task.CompletedTask;

        var json = Encoding.UTF8.GetString(payloadBytes.ToArray());

        Console.ForegroundColor = ConsoleColor.Magenta;
        Console.WriteLine($"\n  📩 CMD received: {json}");
        Console.ResetColor();

        // Fire-and-forget to avoid blocking the MQTT receive pipeline
        _ = Task.Run(() => ProcessCommandAsync(json, CancellationToken.None));
        return Task.CompletedTask;
    }

    /// <summary>Deserializes and processes incoming commands (SESSION_START, SESSION_STOPPED with USER_REQUEST).</summary>
    private async Task ProcessCommandAsync(string json, CancellationToken ct)
    {
        try
        {
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;

            // ── Check for event-based messages (e.g. SESSION_STOPPED from server) ──
            var eventType = root.TryGetProperty("event", out var eventProp)
                ? eventProp.GetString()
                : null;

            if (eventType == "SESSION_STOPPED")
            {
                var reason = root.TryGetProperty("reason", out var reasonProp)
                    ? reasonProp.GetString()
                    : null;

                if (reason == "USER_REQUEST")
                {
                    await HandleUserRequestStopAsync(root, ct);
                    return;
                }
            }

            // ── Check for cmd-based messages (e.g. SESSION_START) ──
            var cmd = root.TryGetProperty("cmd", out var cmdProp)
                ? cmdProp.GetString()
                : null;

            if (cmd != "SESSION_START")
            {
                LogWarning($"Unknown command: {cmd ?? eventType}. Ignoring.");
                return;
            }

            if (cmd == "SESSION_STOP")
            {
                var reason = root.TryGetProperty("reason", out var reasonProp)
                    ? reasonProp.GetString()
                    : null;

                // if (reason == "USER_REQUEST")
                // {
                await HandleUserRequestStopAsync(root, ct);
                return;
                // }
            }

            var socketIndex = root.TryGetProperty("socketIndex", out var siProp)
                ? siProp.GetInt32()
                : -1;

            if (socketIndex < 0 || socketIndex >= SocketCount)
            {
                LogWarning($"Invalid socketIndex: {socketIndex}. Ignoring.");
                return;
            }

            // ── Guard: reject if socket is already in a session ──
            if (_sessions.TryGetValue(socketIndex, out var session) && session.IsCharging)
            {
                LogWarning($"Socket {socketIndex} is already charging (session {session.SessionId}). Discarding.");
                return;
            }

            // ── Extract session parameters ──
            var sessionId = root.TryGetProperty("session_id", out var sidProp)
                ? sidProp.GetString() ?? ""
                : "";

            var energyKwh = root.TryGetProperty("energyKwh", out var eProp)
                ? eProp.GetDouble()
                : 1.0;

            var uptimeSecs = root.TryGetProperty("uptimeSecs", out var uProp)
                ? uProp.GetInt32()
                : 60;

            // ── Start the session ──
            await StartSessionAsync(socketIndex, sessionId, energyKwh, uptimeSecs, ct);
        }
        catch (Exception ex)
        {
            LogWarning($"Failed to process command: {ex.Message}");
        }
    }

    /// <summary>
    /// Handles a SESSION_STOPPED message with reason USER_REQUEST.
    /// Immediately stops the charging session on the specified socket.
    /// </summary>
    private async Task HandleUserRequestStopAsync(JsonElement root, CancellationToken ct)
    {
        var socketIndex = root.TryGetProperty("socketIndex", out var siProp)
            ? siProp.GetInt32()
            : -1;

        if (socketIndex < 0 || socketIndex >= SocketCount)
        {
            LogWarning($"USER_REQUEST stop: invalid socketIndex {socketIndex}. Ignoring.");
            return;
        }

        if (!_sessions.TryGetValue(socketIndex, out var session) || !session.IsCharging)
        {
            LogWarning($"USER_REQUEST stop: socket {socketIndex} is not charging. Ignoring.");
            return;
        }

        Console.ForegroundColor = ConsoleColor.Yellow;
        Console.WriteLine($"\n  🛑 USER_REQUEST received — stopping session {session.SessionId} on socket {socketIndex} immediately");
        Console.ResetColor();

        await StopSessionAsync(socketIndex, "USER_REQUEST", ct);
    }

    #endregion

    #region Session Lifecycle

    /// <summary>
    /// Phase 2: Stores session state, pauses heartbeat, publishes SESSION_STARTED,
    /// then kicks off the telemetry loop for this socket.
    /// </summary>
    private async Task StartSessionAsync(
        int socketIndex, string sessionId, double maxEnergyKwh, int maxUptimeSecs,
        CancellationToken ct)
    {
        var session = _sessions[socketIndex];
        session.IsCharging = true;
        session.SessionId = sessionId;
        session.MaxEnergyKwh = maxEnergyKwh;
        session.MaxUptimeSecs = maxUptimeSecs;
        session.CurrentUptimeSecs = 0;
        session.CurrentEnergyKwh = 0;

        // Pause heartbeat whenever any socket is charging
        _heartbeatPaused = true;

        Console.ForegroundColor = ConsoleColor.Green;
        Console.WriteLine($"\n  ⚡ SESSION_START accepted — socket {socketIndex}, session {sessionId}");
        Console.WriteLine($"     Energy limit: {maxEnergyKwh} kWh | Time limit: {maxUptimeSecs}s");
        Console.ResetColor();

        // ── Publish SESSION_STARTED event ──
        var eventTopic = $"DEVICES/{DeviceId}/event";
        var startedPayload = JsonSerializer.Serialize(new
        {
            @event = "SESSION_STARTED",
            sessionId,
            status = "SUCCESS",
            socketIndex
        });

        await _mqtt.PublishAsync(eventTopic, startedPayload, ct);
        LogEvent($"📤 SESSION_STARTED → {eventTopic}");

        // ── Begin telemetry loop for this socket (runs in background) ──
        _ = RunTelemetryLoopAsync(socketIndex, ct);
    }

    /// <summary>
    /// Phase 3: Publishes telemetry every 5s for the given socket, incrementing
    /// uptimeSecs from 0 toward the session limit. Stops when time runs out.
    /// </summary>
    private async Task RunTelemetryLoopAsync(int socketIndex, CancellationToken ct)
    {
        var session = _sessions[socketIndex];
        var telemetryTopic = $"DEVICES/{DeviceId}/telemetry";

        while (!ct.IsCancellationRequested && session.IsCharging)
        {
            // ── Wait 5s ──
            await Task.Delay(TelemetryIntervalMs, ct);

            session.CurrentUptimeSecs += TelemetryIntervalMs / 1000;

            // Simulate energy proportional to elapsed time
            var progress = (double)session.CurrentUptimeSecs / session.MaxUptimeSecs;
            session.CurrentEnergyKwh = Math.Round(session.MaxEnergyKwh * progress, 6);

            // Clamp to max
            if (session.CurrentEnergyKwh > session.MaxEnergyKwh)
                session.CurrentEnergyKwh = session.MaxEnergyKwh;

            // ── Publish telemetry ──
            var telemetryPayload = JsonSerializer.Serialize(new
            {
                hardwareId = DeviceId,
                socketIndex,
                sessionId = session.SessionId,
                energyKwh = session.CurrentEnergyKwh,
                uptimeSecs = session.CurrentUptimeSecs,
                voltage = 0.00,
                ampe = 0.00
            });

            await _mqtt.PublishAsync(telemetryTopic, telemetryPayload, ct);

            Console.ForegroundColor = ConsoleColor.DarkCyan;
            Console.WriteLine($"  📊 Telemetry [socket {socketIndex}] " +
                $"uptime={session.CurrentUptimeSecs}s/{session.MaxUptimeSecs}s " +
                $"energy={session.CurrentEnergyKwh:F6}/{session.MaxEnergyKwh} kWh");
            Console.ResetColor();

            // ── Check if session time limit reached ──
            if (session.CurrentUptimeSecs >= session.MaxUptimeSecs)
            {
                await StopSessionAsync(socketIndex, "TIME_LIMIT_REACHED", ct);
                return;
            }
        }
    }

    /// <summary>
    /// Phase 4: Publishes SESSION_STOPPED event, clears the socket state,
    /// and resumes heartbeat if no other sockets are charging.
    /// </summary>
    private async Task StopSessionAsync(int socketIndex, string reason, CancellationToken ct)
    {
        var session = _sessions[socketIndex];
        var eventTopic = $"DEVICES/{DeviceId}/event";

        var stoppedPayload = JsonSerializer.Serialize(new
        {
            @event = "SESSION_STOPPED",
            sessionId = session.SessionId,
            energyTotalKwh = session.CurrentEnergyKwh,
            uptimeTotalSecs = session.CurrentUptimeSecs,
            reason,
            socketIndex,
        });

        await _mqtt.PublishAsync(eventTopic, stoppedPayload, ct);

        Console.ForegroundColor = ConsoleColor.Red;
        Console.WriteLine($"\n  🛑 SESSION_STOPPED [socket {socketIndex}] — session {session.SessionId}");
        Console.WriteLine($"     Total energy: {session.CurrentEnergyKwh:F6} kWh | Total time: {session.CurrentUptimeSecs}s");
        Console.WriteLine($"     Reason: {reason}");
        Console.ResetColor();

        // ── Phase 5: Reset this socket ──
        session.IsCharging = false;
        session.SessionId = string.Empty;
        session.CurrentUptimeSecs = 0;
        session.CurrentEnergyKwh = 0;

        // Resume heartbeat only when ALL sockets are idle
        if (!AnySocketCharging())
        {
            _heartbeatPaused = false;
            LogEvent("💓 All sessions ended — heartbeat resumed");
        }
    }

    #endregion

    #region Heartbeat Publishing

    /// <summary>Publishes a heartbeat message reflecting current socket states.</summary>
    private async Task PublishHeartbeatAsync(CancellationToken ct)
    {
        var topic = $"DEVICES/{DeviceId}/heartbeat/0";
        var payload = new
        {
            @event = "HEARTBEAT",
            hardwareId = DeviceId,
            status = "AVAILABLE",
            uptimeSecs = _deviceUptimeSecs,
            sockets = Enumerable.Range(0, SocketCount).Select(i =>
            {
                var s = _sessions[i];
                return new
                {
                    socketIndex = i,
                    alive = true,
                    isCharging = s.IsCharging,
                    voltage = 0.00,
                    ampe = 0.00,
                    power = 0.00
                };
            }).ToArray()
        };

        var json = JsonSerializer.Serialize(payload);
        await _mqtt.PublishAsync(topic, json, ct);

        Console.WriteLine($"  💓 Heartbeat → {topic}  (uptime {_deviceUptimeSecs}s)");
    }

    #endregion

    #region Helpers

    /// <summary>Returns true if any socket has an active charging session.</summary>
    private bool AnySocketCharging() =>
        _sessions.Values.Any(s => s.IsCharging);

    /// <summary>Resets all socket sessions to idle.</summary>
    private void ResetAllSessions()
    {
        _heartbeatPaused = false;
        foreach (var kv in _sessions)
        {
            kv.Value.IsCharging = false;
            kv.Value.SessionId = string.Empty;
            kv.Value.CurrentUptimeSecs = 0;
            kv.Value.CurrentEnergyKwh = 0;
        }
    }

    /// <summary>Logs an event message with cyan color.</summary>
    private static void LogEvent(string message)
    {
        Console.ForegroundColor = ConsoleColor.Cyan;
        Console.WriteLine($"  {message}");
        Console.ResetColor();
    }

    /// <summary>Logs a warning message with dark yellow color.</summary>
    private static void LogWarning(string message)
    {
        Console.ForegroundColor = ConsoleColor.DarkYellow;
        Console.WriteLine($"  ⚠️ {message}");
        Console.ResetColor();
    }

    /// <summary>Prints the simulation mode banner.</summary>
    private static void PrintSimulationBanner()
    {
        Console.ForegroundColor = ConsoleColor.Magenta;
        Console.WriteLine();
        Console.WriteLine("╔══════════════════════════════════════════════════════════╗");
        Console.WriteLine("║     🔌 CHARGING SESSION SIMULATION                      ║");
        Console.WriteLine("║                                                          ║");
        Console.WriteLine("║  Heartbeat → CMD → Session → Telemetry → Stop → Reset   ║");
        Console.WriteLine("║  Press any key to stop simulation and return to menu.    ║");
        Console.WriteLine("╚══════════════════════════════════════════════════════════╝");
        Console.ResetColor();
    }

    #endregion
}
