using Microsoft.AspNetCore.SignalR;

namespace Blood.Api.Hubs;

public sealed class BloodHub : Hub
{
    // Clients connect and receive push messages; no client-to-server methods needed.
    public override async Task OnConnectedAsync()
    {
        await Clients.Caller.SendAsync("Connected", new { message = "RaktSetu live dashboard connected." });
        await base.OnConnectedAsync();
    }
}
