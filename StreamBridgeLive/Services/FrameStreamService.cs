using Microsoft.AspNetCore.SignalR;
using StreamBridgeLive.Hubs;
using System.Diagnostics;

namespace StreamBridgeLive.Services
{
    public class FrameStreamService : BackgroundService
    {
        private readonly IHubContext<StreamHub> _hub;
        private readonly Random rand = new Random();
        private readonly Stopwatch sw = new Stopwatch();

        private int framesSent;
        private int framesReceived;
        private int framesDropped;

        public FrameStreamService(IHubContext<StreamHub> hub)
        {
            _hub = hub;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            sw.Start();
            int frame = 0;

            while (!stoppingToken.IsCancellationRequested)
            {
                frame++;

                int latency = rand.Next(10, 100);
                bool dropped = rand.NextDouble() < 0.1;

                await Task.Delay(latency);

                framesSent++;

                if (dropped)
                {
                    framesDropped++;

                    await _hub.Clients.All.SendAsync(
                        "ReceiveFrame",
                        new { frameId = frame, latency = latency, status = "DROPPED" }
                    );
                }
                else
                {
                    framesReceived++;

                    await _hub.Clients.All.SendAsync(
                        "ReceiveFrame",
                        new { frameId = frame, latency = latency, status = "RECEIVED" }
                    );
                }

                if (frame % 20 == 0)
                {
                    double fps = framesReceived / sw.Elapsed.TotalSeconds;

                    await _hub.Clients.All.SendAsync("Telemetry", new
                    {
                        framesSent,
                        framesReceived,
                        framesDropped,
                        fps
                    });
                }

                await Task.Delay(50);
            }
        }
    }
}