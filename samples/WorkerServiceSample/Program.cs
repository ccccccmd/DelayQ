using DelayQ;
using DelayQ.Sample;
using StackExchange.Redis;

var builder = Host.CreateApplicationBuilder(args);

// Register Redis connection
var redis = await ConnectionMultiplexer.ConnectAsync("192.168.1.55:6379,password=ed4c39b015b0e46f074dbhWuEoUiZ02qWbp6d640999f25c68a932fef815,defaultDatabase=14,connectTimeout=5000");
builder.Services.AddSingleton<IConnectionMultiplexer>(redis);

// Register the delay queue with handler for OrderMessage
builder.Services.AddDelayQueue<OrderMessage, OrderTimeoutHandler>(options =>
{
    options.QueueName = "order-timeout";
    options.ConsumerGroup = "order-service";
    options.PollingInterval = TimeSpan.FromSeconds(1);
    options.MaxConcurrency = 4;
    options.MaxRetries = 3;
    options.StreamMaxLength = 1;
    options.RetryBaseDelay = TimeSpan.FromSeconds(5);
});

// Register a producer worker that enqueues some test messages
builder.Services.AddHostedService<ProducerWorker>();

var host = builder.Build();
host.Run();
