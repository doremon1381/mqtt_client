using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MQTT_Client.Services;

var builder = Host.CreateApplicationBuilder(args);

// ── Register services ──
builder.Services.AddSingleton<MqttClientService>();
builder.Services.AddSingleton<ChargingSessionSimulatorService>();
//builder.Services.AddHostedService<HeartbeatSubscriberService>();
//builder.Services.AddHostedService<StatusSubscriberService>();
builder.Services.AddHostedService<DevicePublisherService>();
builder.Services.AddHostedService<StationSocketsPublishService>();

var app = builder.Build();
app.Run();
