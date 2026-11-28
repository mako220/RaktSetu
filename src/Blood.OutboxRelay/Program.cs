using Blood.Infrastructure;
using Blood.OutboxRelay;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddBloodInfrastructure(builder.Configuration, includeKafkaProducer: true);
builder.Services.AddHostedService<OutboxRelayWorker>();

var host = builder.Build();
host.Run();
