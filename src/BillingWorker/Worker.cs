using System.Linq.Expressions;
using System.Text.Json;
using Amazon.SQS;
using Amazon.SQS.Model;
using BillingWorker.Persistence;
using Microsoft.Extensions.Options;
using Shared;

namespace BillingWorker;

public sealed class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private readonly IAmazonSQS _sqs;
    private readonly IIdempotencyStore _store;
    private readonly SqsWorkerOptions _sqsOptions;
    private readonly BillingWorkerOptions _billingOptions;

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNameCaseInsensitive = true
    };

    public Worker(
        ILogger<Worker> logger,
        IAmazonSQS sqs,
        IIdempotencyStore store,
        SqsWorkerOptions sqsOptions,
        BillingWorkerOptions billingOptions)
    {
        _logger = logger;
        _sqs = sqs;
        _store = store;
        _sqsOptions = sqsOptions;
        _billingOptions = billingOptions;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation(
            "BillingWorker starting. QueueUrl={QueueUrl}, WaitTimeSeconds={Wait}, VisibilityTimeoutSeconds={Vis}, MaxMessages={Max}", _sqsOptions.QueueUrl, _sqsOptions.WaitTimeSeconds, _sqsOptions.VisibilityTimeoutSeconds, _sqsOptions.MaxNumberOfMessages);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var request = new ReceiveMessageRequest
                {
                    QueueUrl = _sqsOptions.QueueUrl,
                    WaitTimeSeconds = _sqsOptions.WaitTimeSeconds,              // long polling :contentReference[oaicite:6]{index=6}
                    MaxNumberOfMessages = _sqsOptions.MaxNumberOfMessages,      // up to 10 :contentReference[oaicite:7]{index=7}
                    VisibilityTimeout = _sqsOptions.VisibilityTimeoutSeconds,   // processing window :contentReference[oaicite:8]{index=8}
                    AttributeNames = new List<string> { "AproximateReceiveCount" }
                };

                var response = await _sqs.ReceiveMessageAsync(request, stoppingToken);

                if (response.Messages.Count == 0)
                {
                    continue;
                }

                foreach (var msg in response.Messages)
                {
                    await HandleMessageAsync(msg, stoppingToken);
                }

            }
            catch (OperationCanceledException)
            {
                // normal shutdown
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Top-level loop error (will continue).");
                await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
            }

            _logger.LogInformation("BillingWorker stopping.");
        }
    }

    private async Task HandleMessageAsync(Message msg, CancellationToken ct)
    {

    }
}
