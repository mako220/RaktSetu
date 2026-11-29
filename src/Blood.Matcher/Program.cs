using Blood.Infrastructure;
using Blood.Matcher;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddBloodInfrastructure(builder.Configuration, includeKafkaProducer: false);
builder.Services.AddSingleton<MatcherService>();
builder.Services.AddHostedService<MatcherConsumerWorker>();
builder.Services.AddHostedService<EscalationWorker>();

var host = builder.Build();
host.Run();
