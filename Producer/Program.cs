using RabbitMQ.Client;
using System.Text;

Console.WriteLine("Producer");


// for docker use --> docker run -d --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:4-management
//var factory = new ConnectionFactory
//{
//    HostName = "localhost",
//    Port = 5672,
//    UserName = "guest",      // or guest if you didn’t change it
//    Password = "guest",  // match your docker env
//    VirtualHost = "/"
//};

var factory = new ConnectionFactory
{
    HostName = "192.168.80.20",
    Port = 5672,
    UserName = "guest",      // or guest if you didn’t change it
    Password = "guest",  // match your docker env
    VirtualHost = "/"
};

using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync();

#region simple queue for a single consumer 
// to decalre a queue 
//await channel.QueueDeclareAsync(
//    queue: "message",
//    durable: true,
//    exclusive: false,
//    autoDelete: false,
//    arguments: null
//    );

//for (int i = 0; i < 10; i++)
//{
//    var message = $"{DateTime.UtcNow}-{Guid.NewGuid()}";
//    var body = Encoding.UTF8.GetBytes(message);

//    await channel.BasicPublishAsync(
//        exchange: string.Empty,
//        routingKey: "message",
//        mandatory: true,
//        basicProperties: new BasicProperties { Persistent = true },
//        body: body);

//    Console.WriteLine($"Sent: {message}");

//    await Task.Delay(1000);
//}
#endregion

#region fanout if same message needs to be consumed by multiple consumers
// to decalre a queue 
await channel.ExchangeDeclareAsync(
    exchange: "messages",
    durable: true,
    autoDelete: false,
    type: ExchangeType.Fanout
    );

for (int i = 0; i < 10; i++)
{
    var message = $"{DateTime.UtcNow}-{Guid.NewGuid()}";
    var body = Encoding.UTF8.GetBytes(message);

    await channel.BasicPublishAsync(
        exchange: "messages",
        routingKey: string.Empty,
        mandatory: true,
        basicProperties: new BasicProperties { Persistent = true },
        body: body);

    Console.WriteLine($"Sent: {message}");

    await Task.Delay(1000);
}
#endregion