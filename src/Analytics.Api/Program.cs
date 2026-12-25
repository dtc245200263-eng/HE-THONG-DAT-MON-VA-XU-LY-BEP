using Analytics.Api;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddHostedService<OrderEventAnalyticsSubscriber>();

await builder.Build().RunAsync();
