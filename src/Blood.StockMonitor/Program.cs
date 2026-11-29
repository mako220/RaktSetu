using Blood.Infrastructure;
using Blood.StockMonitor;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddBloodInfrastructure(builder.Configuration, includeKafkaProducer: true);
builder.Services.AddHostedService<StockMonitorWorker>();

var host = builder.Build();
host.Run();
