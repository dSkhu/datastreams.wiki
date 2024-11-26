using System;
using System.Collections.Generic;

public class EventRoot
{
    public Event Event { get; set; }
}

public class Event
{
    public Topic Topic { get; set; }
    public Payload Payload { get; set; }
    public List<Correlate> Correlate { get; set; }
}

public class Topic
{
    public string Name { get; set; }
    public string Setup { get; set; }
    public string Action { get; set; }
    public string Version { get; set; }
}

public class Payload
{
    public string PlayerRegulatedAccountStatus { get; set; }
    public string PlayerRegulatedAccountStatusChangeReason { get; set; }
    public DateTime ChangeDate { get; set; }
    public string PlayerRegulatedAccountStatusChangedBy { get; set; }
    public string PlayerRegulatedAccountStatusCallingProc { get; set; }
    public DateTime LastModified { get; set; }
}

public class Correlate
{
    public string Class { get; set; }
    public string Object { get; set; }
    public List<Identifier> Identifiers { get; set; }
}

public class Identifier
{
    public string Column { get; set; }
    public string Value { get; set; }
}
2. appsettings.json
The configuration file defines the database connection string and Kafka consumer settings.

json
Copy code
{
  "ConnectionStrings": {
    "DefaultConnection": "Server=your-server;Database=your-database;User Id=your-username;Password=your-password;"
  },
  "KafkaConfig": {
    "BootstrapServers": "localhost:9092",
    "Topic": "PlayerRegulatedAccountStatusTopic",
    "GroupId": "PlayerStatusConsumerGroup"
  }
}
3. Dapper Context
Manages the database connection.

csharp
Copy code
using System.Data;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;

public class DapperContext
{
    private readonly string _connectionString;

    public DapperContext(IConfiguration configuration)
    {
        _connectionString = configuration.GetConnectionString("DefaultConnection");
    }

    public IDbConnection CreateConnection() => new SqlConnection(_connectionString);
}
4. Repository Pattern
Defines a generic repository for database interaction.

IGenericRepository:
csharp
Copy code
using System.Threading.Tasks;

public interface IGenericRepository<T>
{
    Task InsertAsync(string query, T parameters);
}
GenericRepository Implementation:
csharp
Copy code
using System.Data;
using System.Threading.Tasks;
using Dapper;

public class GenericRepository<T> : IGenericRepository<T>
{
    private readonly DapperContext _context;

    public GenericRepository(DapperContext context)
    {
        _context = context;
    }

    public async Task InsertAsync(string query, T parameters)
    {
        using (var connection = _context.CreateConnection())
        {
            await connection.ExecuteAsync(query, parameters);
        }
    }
}
5. Kafka Consumer
Consumes messages from Kafka, processes JSON data, and inserts into the database.

Main Program:
csharp
Copy code
using System;
using System.Linq;
using System.Threading.Tasks;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using Newtonsoft.Json;

class Program
{
    static async Task Main(string[] args)
    {
        var configuration = new ConfigurationBuilder()
            .AddJsonFile("appsettings.json")
            .Build();

        var dapperContext = new DapperContext(configuration);
        var repository = new GenericRepository<dynamic>(dapperContext);

        var kafkaConfig = new ConsumerConfig
        {
            BootstrapServers = configuration["KafkaConfig:BootstrapServers"],
            GroupId = configuration["KafkaConfig:GroupId"],
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        string topic = configuration["KafkaConfig:Topic"];

        using (var consumer = new ConsumerBuilder<Ignore, string>(kafkaConfig).Build())
        {
            consumer.Subscribe(topic);
            Console.WriteLine("Kafka Consumer started. Press Ctrl+C to exit...");

            try
            {
                while (true)
                {
                    var consumeResult = consumer.Consume();
                    Console.WriteLine($"Message received: {consumeResult.Value}");

                    // Deserialize JSON data
                    EventRoot eventData = JsonConvert.DeserializeObject<EventRoot>(consumeResult.Value);

                    // Insert into database
                    await InsertIntoDatabaseAsync(eventData, repository);
                }
            }
            catch (OperationCanceledException)
            {
                consumer.Close();
                Console.WriteLine("Kafka Consumer closed.");
            }
        }
    }

    static async Task InsertIntoDatabaseAsync(EventRoot eventData, IGenericRepository<dynamic> repository)
    {
        // Extract data for insertion
        var payload = eventData.Event.Payload;
        var correlate = eventData.Event.Correlate;

        var query = @"
            INSERT INTO EventData (
                EventPayloadID,
                EventPayloadRecordID,
                EventPayloadGenerated,
                HubPlayerRegulatedAccountStatusID,
                SourceLocationID,
                HubPlayerID,
                PlayerRegulatedAccountStatus,
                PlayerRegulatedAccountStatusChangeReason,
                ChangeDate,
                PlayerRegulatedAccountStatusChangedBy,
                PlayerRegulatedAccountStatusCallingProc,
                LastModified,
                CreatedDateTime,
                CaptureDateTime
            ) VALUES (
                @EventPayloadID,
                @EventPayloadRecordID,
                @EventPayloadGenerated,
                @HubPlayerRegulatedAccountStatusID,
                @SourceLocationID,
                @HubPlayerID,
                @PlayerRegulatedAccountStatus,
                @PlayerRegulatedAccountStatusChangeReason,
                @ChangeDate,
                @PlayerRegulatedAccountStatusChangedBy,
                @PlayerRegulatedAccountStatusCallingProc,
                @LastModified,
                @CreatedDateTime,
                @CaptureDateTime
            )";

        var parameters = new
        {
            EventPayloadID = int.Parse(correlate[0].Identifiers.First(i => i.Column == "EventPayloadID").Value),
            EventPayloadRecordID = int.Parse(correlate[0].Identifiers.First(i => i.Column == "EventPayloadRecordID").Value),
            EventPayloadGenerated = DateTime.Parse(correlate[0].Identifiers.First(i => i.Column == "EventPayloadGenerated").Value),
            HubPlayerRegulatedAccountStatusID = correlate[1].Identifiers.First(i => i.Column == "HubPlayerRegulatedAccountStatusID").Value,
            SourceLocationID = int.Parse(correlate[1].Identifiers.First(i => i.Column == "SourceLocationID").Value),
            HubPlayerID = correlate[1].Identifiers.First(i => i.Column == "HubPlayerID").Value,
            PlayerRegulatedAccountStatus = payload.PlayerRegulatedAccountStatus,
            PlayerRegulatedAccountStatusChangeReason = payload.PlayerRegulatedAccountStatusChangeReason,
            ChangeDate = payload.ChangeDate,
            PlayerRegulatedAccountStatusChangedBy = payload.PlayerRegulatedAccountStatusChangedBy,
            PlayerRegulatedAccountStatusCallingProc = payload.PlayerRegulatedAccountStatusCallingProc,
            LastModified = payload.LastModified,
            CreatedDateTime = DateTime.Parse(correlate[2].Identifiers.First(i => i.Column == "CreatedDateTime").Value),
            CaptureDateTime = DateTime.Parse(correlate[2].Identifiers.First(i => i.Column == "CaptureDateTime").Value)
        };

        await repository.InsertAsync(query, parameters);
    }
}
6. SQL Table Definition
The EventData table should be created as follows:

sql
Copy code
CREATE TABLE EventData (
    EventPayloadID INT,
    EventPayloadRecordID INT,
    EventPayloadGenerated DATETIME,
    HubPlayerRegulatedAccountStatusID NVARCHAR(50),
    SourceLocationID INT,
    HubPlayerID NVARCHAR(50),
    PlayerRegulatedAccountStatus NVARCHAR(50),
    PlayerRegulatedAccountStatusChangeReason NVARCHAR(255),
    ChangeDate DATETIME,
    PlayerRegulatedAccountStatusChangedBy NVARCHAR(50),
    PlayerRegulatedAccountStatusCallingProc NVARCHAR(100),
    LastModified DATETIME,
    CreatedDateTime DATETIME,
    CaptureDateTime DATETIME
);