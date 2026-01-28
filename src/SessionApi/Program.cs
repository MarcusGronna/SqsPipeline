using Amazon.SQS;
using Amazon.SQS.Model;
using Shared;
using System.Text.Json;

var builder = WebApplication.CreateBuilder(args);

// AWS SDK integration
builder.Services.AddDefaultAWSOptions(builder.Configuration.GetAWSOptions());
builder.Services.AddAWSService<IAmazonSQS>();

var app = builder.Build();

app.MapPost(
    "/sessions/completed", 
    async (
        ChargeSessionCompleted evt,
        IAmazonSQS sqs,
        IConfiguration config,
        CancellationToken ct) =>
    {
        var queueUrl = config["SQS_QUEUE_URL"];
        if (string.IsNullOrWhiteSpace(queueUrl))
        {
            return Results.Problem("Misisng environment variable SQS_QUEUE_URL");
        }

        var body = JsonSerializer.Serialize(evt);

        await sqs.SendMessageAsync(new SendMessageRequest
        {
            QueueUrl = queueUrl,
            MessageBody = body
        }, ct);

        return Results.Accepted();
    }
);

app.Run();
