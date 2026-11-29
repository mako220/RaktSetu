using Blood.Infrastructure;
using Blood.Notifier;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddBloodInfrastructure(builder.Configuration, includeKafkaProducer: true);
builder.Services.AddSingleton<DonorNotificationChannel>();
builder.Services.AddSingleton<CircuitBreakerService>();
builder.Services.AddHostedService<NotifierWorker>();

var host = builder.Build();
host.Run();
