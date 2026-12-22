using DelayQ;
using DelayQ.Sample;

var builder = Host.CreateApplicationBuilder(args);
var settings = new QueueSettings(builder.Configuration);

builder.Services.AddDelayQ(q =>
{
    q.UseRedis(builder.Configuration.GetConnectionString("Redis"));
    q.ConfigureDefaults(settings.Apply);
    q.AddHandlersFromAssemblyContaining<Program>();
});
settings.ValidateMatches();

builder.Services.AddHostedService<ProducerWorker>();
await builder.Build().RunAsync();
