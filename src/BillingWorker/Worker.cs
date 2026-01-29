using System.Text.Json;
using Amazon.SQS;
using Amazon.SQS.Model;
using BillingWorker.Persistence;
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
                    WaitTimeSeconds = _sqsOptions.WaitTimeSeconds,              // long polling
                    MaxNumberOfMessages = _sqsOptions.MaxNumberOfMessages,      // up to 10
                    VisibilityTimeout = _sqsOptions.VisibilityTimeoutSeconds,   // processing window
                    MessageSystemAttributeNames = new List<string> { "AproximateReceiveCount" }
                };

                var response = await _sqs.ReceiveMessageAsync(request, stoppingToken);

                var messages = response?.Messages ?? [];

                if (messages.Count == 0)
                {
                    continue;
                }

                foreach (var msg in messages)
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
        var receiveCount = 
            msg.Attributes is not null &&
            msg.Attributes.TryGetValue("ApproximateReceiveCount", out var rc) 
            ? rc 
            : "?";
        _logger.LogInformation("Received message. MessageId={MessageId}, ApproxReceiveCount={ReceiveCount}", msg.MessageId, receiveCount);

        if (string.IsNullOrWhiteSpace(msg.Body))
        {
            _logger.LogError("Message body was empty/null. Leaving message for retry/DLQ. MessageId={MessageId}", msg.MessageId);
            return;
        }

        ChargeSessionCompleted? evt;
        try
        {
            evt = JsonSerializer.Deserialize<ChargeSessionCompleted>(msg.Body, JsonOptions);
            if (evt is null) throw new JsonException("Deserialized event was null");
        }
        catch (Exception ex)
        {
            // Poison message: go to DLQ after maxReceiveCount 'cause we don't delete
            _logger.LogError(ex, "Failed to deserialize message body. Leaving message for retry/DLQ. MessageId={MessageId}", msg.MessageId);
            return;
        }

        // --- Idempotency key is mandatory for safe processing ---
        if (string.IsNullOrWhiteSpace(evt.IdempotencyKey))
        {
            _logger.LogError("Missing IdempotencyKey. Leaving message for retry/DLQ. MessageId={MessageId}", msg.MessageId);
            return;
        }

        var lease = TimeSpan.FromSeconds(_billingOptions.LeaseSeconds);

        IdempotencyAcquireResult acquire;
        try
        {
            acquire = await _store.TryAcquireAsync(evt.IdempotencyKey, lease, ct);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Idempotency store error. Leaving message for retry/DLQ. MessageId={MessageId}", msg.MessageId);
            return;
        }

        if (acquire == IdempotencyAcquireResult.AlreadyCompleted)
        {
            _logger.LogWarning("Duplicate detected (AlreadyCompleted). Deleting message without re-processing. IdempotencyKey={Key}", evt.IdempotencyKey);
            await DeleteAsync(msg, ct);
            return;
        }

        // Acquired
        try
        {
            await ProcessBillingAsync(evt, ct);

            await _store.MarkCompletedAsync(evt.IdempotencyKey, evt, ct);

            await DeleteAsync(msg, ct);

            _logger.LogInformation(
                "Processed OK. SessionId={SessionId}, VehicleId{VehicleId}, Kwh={Kwh}, PriceEur={Price}, IdempotencyKey={Key}",
                evt.SessionId, evt.VehicleId, evt.Kwh, evt.PriceEur, evt.IdempotencyKey);
        }
        catch (Exception ex)
        {
            // Important: no DeleteMessage -> SQS retry -> DLQ after maxReceiveCount
            _logger.LogError(ex,
                "Processing failed. Message will be retried and may go to DLQ. SessionId={SessionId}, IdempotencyKey={Key}",
                evt.SessionId, evt.IdempotencyKey);

            try
            {
                await _store.ReleaseAsync(evt.IdempotencyKey, ex, ct);
            }
            catch (Exception releaseEx)
            {
                _logger.LogError(releaseEx, "Failed to release idempotency lease (will rely on lease expiry). Key={Key}",
                    evt.IdempotencyKey);
            }
        }
    }

    private async Task ProcessBillingAsync(ChargeSessionCompleted evt, CancellationToken ct)
    {
        // Demo-function: here we would normally call on "billing engine", write to DB, etc.
        // For DLQ-test: trigger a derministic error.
        if (_billingOptions.SimulateFailure)
        {
            throw new InvalidOperationException("Simulated failure (BILLING_SIMULATE_FAILURE=true).");
        }

        if (!string.IsNullOrWhiteSpace(_billingOptions.FailOnVehicleId) && string.Equals(evt.VehicleId, _billingOptions.FailOnVehicleId, StringComparison.OrdinalIgnoreCase)) 
        { 
            throw new InvalidOperationException($"Posion-pill failure for VehicleId={evt.VehicleId}"); 
        }

        // Simulate some work
        await Task.Delay(150, ct);
    }

    private async Task DeleteAsync(Message msg, CancellationToken ct)
    {
        // Delete demands ReceiptHandle from this receive.
        await _sqs.DeleteMessageAsync(new DeleteMessageRequest
        {
            QueueUrl = _sqsOptions.QueueUrl,
            ReceiptHandle = msg.ReceiptHandle
        }, ct);
    }
}
