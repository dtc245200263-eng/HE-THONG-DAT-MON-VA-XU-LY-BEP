using Microsoft.AspNetCore.Server.Kestrel.Core;
using Kitchen.GrpcService.Services;

var builder = WebApplication.CreateBuilder(args);

builder.WebHost.ConfigureKestrel(options =>
{
    options.ListenLocalhost(5101, listenOptions =>
        listenOptions.Protocols = HttpProtocols.Http2);
});

builder.Services.AddGrpc();

var app = builder.Build();

app.MapGet("/", () => Results.Ok(new
{
    service = "Kitchen.GrpcService",
    protocol = "gRPC over HTTP/2",
    status = "running"
}));

app.MapGrpcService<KitchenGrpcService>();

app.Run();
