using Shared;

namespace BillingWorker.Persistence;

public enum IdempotencyAcquireResult
{
    Acquired,
    AlreadyCompleted,
    NotAcquired
}

public interface IIdempotencyStore
{
    Task EnsureCreatedAsync(CancellationToken ct);
    
    Task<IdempotencyAcquireResult> TryAcquireAsync(
        string idempotencyKey, 
        TimeSpan leaseDuration, 
        CancellationToken ct); 

    Task MarkCompletedAsync(string idempotencyKey, ChargeSessionCompleted evt, CancellationToken ct);

    Task ReleaseAsync(string idempotencyKey, Exception ex, CancellationToken ct);
}