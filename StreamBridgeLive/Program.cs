using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using StreamBridgeLive.Hubs;
using StreamBridgeLive.Services;

var builder = WebApplication.CreateBuilder(args);

// enable SignalR
builder.Services.AddSignalR();

// run background streaming simulator
builder.Services.AddHostedService<FrameStreamService>();

var app = builder.Build();

// enable static web files
app.UseDefaultFiles();
app.UseStaticFiles();

// signalr endpoint
app.MapHub<StreamHub>("/streamHub");

app.Run();