using Amazon.Extensions.NETCore.Setup;
using Amazon.SQS;
using BillingWorker;
using BillingWorker.Persistence;
using Microsoft.Extensions.Options;

var builder = Host.CreateApplicationBuilder(args);

// ---- Configuration (env vars + appsettings) ----
// Primary: env var SQS_QUEUEU_URL 
var queueUrl = builder.Configuration["SQS_QUEUE_URL"];
if (string.IsNullOrWhiteSpace(queueUrl))
{
    throw new InvalidOperationException("Missing required env var: SQS_QUEUE_URL");
}

// Optional tuning via env vars (good for quick DLQ-tests localy)
int waitTimeSeconds = int.TryParse(
    builder.Configuration["SQS_WAIT_TIME_SECONDS"], 
    out var w) ? w : 20; // long polling
int visibilityTimeoutSeconds = int.TryParse(
    builder.Configuration["SQS_VISIBILITY_TIMEOUT_SECONDS"],
    out var v) ? v : 10;
int maxNumberOfMessages = int.TryParse(
    builder.Configuration["SQS_MAX_MESSAGES"], out var m) ? m : 5;

// SQLite file in repo root as default (can override with BILLING_DB_PATH)
var dbPath = builder.Configuration["BILLING_DB_PATH"] ?? "billingworker.db";
var sqliteConnectionString = $"Data Source={dbPath}";

// Poison-pill toggle
var failOnVehicleId = builder.Configuration["BILLING_FAIL_ON_VEHICLE-ID"];
var simulateFailure = bool.TryParse(
    builder.Configuration["BILLING_SIMULATE_FAILURE"], 
    out var sf) && sf;

// Bind options (easy without appsettings here)
builder.Services.AddSingleton(new SqsWorkerOptions
{
    QueueUrl = queueUrl,
    WaitTimeSeconds = waitTimeSeconds,
    VisibilityTimeoutSeconds = visibilityTimeoutSeconds,
    MaxNumberOfMessages = maxNumberOfMessages
});

builder.Services.AddSingleton(new BillingWorkerOptions
{
    FailOnVehicleId = failOnVehicleId,
    SimulateFailure = simulateFailure,
    LeaseSeconds = Math.Max(visibilityTimeoutSeconds - 1, 5), // lease ~ visibility (min 5s)
});

builder.Services.AddSingleton(new SqliteOptions
{
    ConnectionString = sqliteConnectionString,
});

// ---- AWS SDK DI integration ----
// Uses AWS credential chain
builder.Services.AddDefaultAWSOptions(builder.Configuration.GetAWSOptions());
builder.Services.AddAWSService<IAmazonSQS>();

// ---- Persistence + Worker ----
builder.Services.AddSingleton<IIdempotencyStore, SqliteIdempotencyStore>();
builder.Services.AddHostedService<Worker>();

var host = builder.Build();

// Ensure SQLite schema exists before starting loop
using (var scope = host.Services.CreateScope())
{
    var store = scope.ServiceProvider.GetRequiredService<IIdempotencyStore>();
    await store.EnsureCreatedAsync(CancellationToken.None);
}

await host.RunAsync();

// -------- Options records ----------
namespace BillingWorker
{
    public sealed class SqsWorkerOptions
    {
        public required string QueueUrl { get; init; }
        public int WaitTimeSeconds { get; init; } = 20;
        public int VisibilityTimeoutSeconds { get; init; } = 10;
        public int MaxNumberOfMessages { get; init; } = 5;
    }

    public sealed class BillingWorkerOptions
    {
        public bool SimulateFailure { get; init; }
        public string? FailOnVehicleId { get; init; }
        public int LeaseSeconds { get; init; } = 9;
    }

    public sealed class SqliteOptions
    {
        public required string ConnectionString { get; init; }
    }
}
