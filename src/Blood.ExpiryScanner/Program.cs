using Blood.Infrastructure;
using Blood.ExpiryScanner;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddBloodInfrastructure(builder.Configuration, includeKafkaProducer: true);
builder.Services.AddHostedService<ExpiryScannerWorker>();

var host = builder.Build();
host.Run();
