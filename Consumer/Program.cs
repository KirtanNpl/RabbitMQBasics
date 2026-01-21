using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

Console.WriteLine("Consumer 1");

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

# region single message queue for one consumer
// to decalre a queue 
//await channel.QueueDeclareAsync(
//    queue: "message",
//    durable: true,
//    exclusive: false,
//    autoDelete: false,
//    arguments: null
//    );

//Console.WriteLine("Waiting for message");

//var consumer = new AsyncEventingBasicConsumer(channel);

//// creating async delegate to consume message from the queue
//consumer.ReceivedAsync += async (sender, eventsArgs) =>
//{
//    byte[] body = eventsArgs.Body.ToArray();
//    string message = Encoding.UTF8.GetString(body);

//    // you also can deserialize the message if strongly typed like JSON

//    Console.WriteLine($"Received: {message}");

//    // acknowledgement to broker that message is received so that message will be removed from the queue and same message won't be traced again

//    await ((AsyncEventingBasicConsumer)sender).Channel.BasicAckAsync(eventsArgs.DeliveryTag, multiple: false);
//};


//await channel.BasicConsumeAsync("message", autoAck: false, consumer); // auto ack is false for manually acknowledge the message

//Console.ReadLine();


#endregion

#region fanout 

await channel.ExchangeDeclareAsync(
    exchange: "messages",
    durable: true,
    autoDelete: false,
    type: ExchangeType.Fanout
    );

await channel.QueueDeclareAsync(
    queue: "messages-1",
    durable: true,
    exclusive: false,
    autoDelete: false,
    arguments: null
    );

await channel.QueueBindAsync("messages-1", "messages", string.Empty);

Console.WriteLine("Waiting for message");

var consumer = new AsyncEventingBasicConsumer(channel);

// creating async delegate to consume message from the queue
consumer.ReceivedAsync += async (sender, eventsArgs) =>
{
    byte[] body = eventsArgs.Body.ToArray();
    string message = Encoding.UTF8.GetString(body);

    // you also can deserialize the message if strongly typed like JSON

    Console.WriteLine($"Received: {message}");

    // acknowledgement to broker that message is received so that message will be removed from the queue and same message won't be traced again

    await ((AsyncEventingBasicConsumer)sender).Channel.BasicAckAsync(eventsArgs.DeliveryTag, multiple: false);
};


await channel.BasicConsumeAsync("messages-1", autoAck: false, consumer); // auto ack is false for manually acknowledge the message

Console.ReadLine();

#endregion

