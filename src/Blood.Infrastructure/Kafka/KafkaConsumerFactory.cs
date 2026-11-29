using Confluent.Kafka;

namespace Blood.Infrastructure.Kafka;

public static class KafkaConsumerFactory
{
    public static IConsumer<string, string> Create(string bootstrapServers, string groupId)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = groupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false
        };

        return new ConsumerBuilder<string, string>(config).Build();
    }
}
