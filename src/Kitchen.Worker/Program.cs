using Kitchen.Worker;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddHttpClient();
builder.Services.AddHostedService<KitchenOrderWorker>();

await builder.Build().RunAsync();
