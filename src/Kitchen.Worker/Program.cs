using Kitchen.Worker;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddHostedService<KitchenOrderWorker>();

await builder.Build().RunAsync();
