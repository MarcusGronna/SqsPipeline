namespace Shared;

public sealed record ChargeSessionCompleted(
    string SessionID,
    string VehicleId,
    decimal Kwh,
    decimal PriceEur,
    DateTimeOffset StartedAt,
    DateTimeOffset EndedAt,
    string IdempotencyKey
);
