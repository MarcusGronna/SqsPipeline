# sqs-mini — .NET + AWS SQS event-driven pipeline (Pulumi IaC)

A small, interview-friendly mini project that demonstrates a realistic event-driven flow on AWS using:
- **.NET** (C#)
- **AWS SQS** (Standard Queue + DLQ)
- **Pulumi (C#)** for Infrastructure as Code (IaC)

The goal is to provide a small but realistic project for building and testing event-driven behavior with .NET and AWS SQS, including at-least-once delivery, idempotent processing, retries, and DLQ handling—and to make it runnable by other developers using their own AWS accounts and IAM credentials.

---

## What this project shows

- A clean separation between **infrastructure** (`infra/`) and **application code** (`src/`)
- Producer → Queue → Consumer flow:
  - **SessionApi** publishes events to **SQS**
  - **BillingWorker** consumes events with **long polling**
- **At-least-once delivery** (SQS Standard) and why consumers must be **idempotent**
- **DLQ behavior** via `RedrivePolicy` and `maxReceiveCount`
- Practical local development:
  - runtime configuration via **environment variables**
  - AWS SDK credential chain usage
  - clear logging for demos

---

## Repository structure

- `infra/`
  - Pulumi project (C#) provisioning:
    - Main SQS Standard Queue
    - Dead-letter queue (DLQ)
    - Redrive policy (DLQ redrive after `maxReceiveCount`)
    - Outputs such as `QueueUrl`

- `src/`
  - `Shared/`  
    Event contract(s), e.g. `ChargeSessionCompleted`
  - `SessionApi/`  
    Minimal API producer that publishes events to SQS
  - `BillingWorker/`  
    Worker Service consumer that long-polls SQS and processes messages idempotently using SQLite

---

## Prerequisites

Local machine:
- **.NET SDK** (8.0+ recommended)
- **Pulumi CLI**
- **AWS CLI**
- PowerShell (Windows) or any shell capable of exporting environment variables
- (Optional) Postman or curl

AWS:
- An AWS account
- IAM credentials for local development (e.g. an IAM user with access keys)

---

## AWS credentials (local)

### Configure AWS CLI
Create IAM credentials (e.g. an IAM user with access keys) and run:

```powershell
aws configure
# AWS Access Key ID: ...
# AWS Secret Access Key: ...
# Default region name: eu-north-1
# Default output format: json
```

Verify credentials:
```powershell
aws sts get-caller-identity
```
If this works, the AWS SDK for .NET will typically be able to resolve credentials locally as well (via the default credential chain).

## Provision infrastructure (Pulumi)
From repository root:

```powershell
pulumi -C infra stack select sandbox 2>$null
# If the stack does not exist yet:
pulumi -C infra stack init sandbox

pulumi -C infra config set aws:region eu-north-1
pulumi -C infra up --stack sandbox
```

Get the SQS queue URL from Pulumi outputs:
```powershell
pulumi -C infra stack output QueueUrl --stack sandbox
```
- Note: If you are already inside the `infra/` folder, do NOT use -C infra:
  ```powershell
  pulumi stack output QueueUrl --stack sandbox
  ```

## Runtime configuration (environment variables)
### Important behavior

Environment variables set in a terminal session are session-scoped.
They exist only for that terminal process and child processes started from it. Closing the terminal removes them.

### Required

* `SQS_QUEUE_URL` — the main queue URL

### Optional (BillingWorker tuning)

* `SQS_WAIT_TIME_SECONDS` (default: 20) — long polling duration

* `SQS_VISIBILITY_TIMEOUT_SECONDS` (default: 10) — processing window per receive

* `SQS_MAX_MESSAGES` (default: 5) — max messages per receive (up to 10)

* `BILLING_DB_PATH` (default: `billingworker.db`) — SQLite file path for idempotency

* `BILLING_FAIL_ON_VEHICLE_ID` — poison pill trigger to force failures

* `BILLING_SIMULATE_FAILURE` — set to true to always fail (DLQ testing)

## Quick start (local)
### 1) Export `SQS_QUEUE_URL` from Pulumi output
From repo root:

```powershell
$env:SQS_QUEUE_URL = (pulumi -C infra stack output QueueUrl --stack sandbox)
echo $env:SQS_QUEUE_URL
```

### 2) Run BillingWorker (Terminal A)
```powershell
# Optional: faster retries for demo
$env:SQS_VISIBILITY_TIMEOUT_SECONDS = "10"
$env:SQS_WAIT_TIME_SECONDS = "20"
$env:SQS_MAX_MESSAGES = "5"

# SQLite file (runtime artifact)
$env:BILLING_DB_PATH = "billingworker.db"

dotnet run --project .\src\BillingWorker\
```

### 3) Run SessionApi (Terminal B)
Make sure SQS_QUEUE_URL is also set in this terminal (or via launchSettings).

```powershell
$env:SQS_QUEUE_URL = (pulumi -C infra stack output QueueUrl --stack sandbox)
dotnet run --project .\src\SessionApi\
```

## Producer API (SessionApi)
* `POST /sessions/completed`
* Returns `202 Accepted` on successful publish to SQS
Example payload (adjust field names to match `Shared` contract):

```json
{
  "sessionId": "S-1001",
  "vehicleId": "V-OK",
  "kwh": 21.4,
  "priceEur": 9.99,
  "startedAt": "2026-01-28T14:00:00Z",
  "endedAt": "2026-01-28T14:30:00Z",
  "idempotencyKey": "demo-001"
}
```

Example curl (use the port printed by SessionApi on startup):

```bash
curl -X POST "http://localhost:<PORT>/sessions/completed" \
  -H "Content-Type: application/json" \
  -d '{
    "sessionId": "S-1001",
    "vehicleId": "V-OK",
    "kwh": 21.4,
    "priceEur": 9.99,
    "startedAt": "2026-01-28T14:00:00Z",
    "endedAt": "2026-01-28T14:30:00Z",
    "idempotencyKey": "demo-001"
  }'
```

## Testing scenarios
### 1) Normal processing (happy path)

1. Start BillingWorker
2. Send a new event via SessionApi with a new idempotencyKey
3. Expected:
  - Worker logs a successful processing message
  - Message disappears from the main queue
  - SQLite idempotency store marks the key as completed

### 2) Duplicate delivery → idempotency
1. Send the same payload again (same idempotencyKey)
2. Expected:
   - Worker detects a duplicate (already completed)
   - Worker deletes the message without double-processing side effects

## 3) Failure → retries → DLQ
Use a deterministic “poison pill”:
1. In the BillingWorker terminal, set failure trigger and restart the worker:
   ```powershell
   $env:BILLING_FAIL_ON_VEHICLE_ID = "FAIL"
    $env:SQS_VISIBILITY_TIMEOUT_SECONDS = "5"
    dotnet run --project .\src\BillingWorker\
   ```
2. Send an event with `vehicleId = "FAIL"` and a new `idempotencyKey`
3. Expected:
   * Worker throws and does NOT delete the message
   * Message is retried (ApproximateReceiveCount increases)
   * After `maxReceiveCount`, the message is moved to the DLQ
You can verify DLQ messages in AWS Console (SQS → DLQ → poll/receive).

Optional: inspect redrive policy via AWS CLI:
```bash
aws sqs get-queue-attributes --queue-url <MAIN_QUEUE_URL> --attribute-names RedrivePolicy
```

## Idempotency store (SQLite)
BillingWorker uses a local SQLite database file to ensure idempotent processing (SQS Standard can deliver duplicates).

This database is a **runtime artifact** and should not be versioned in Git.

Recommended `.gitignore` entries:
```gitignore
# SQLite runtime artifacts
*.db
*.sqlite
*.sqlite3
*.db-shm
*.db-wal
```

## Can other developers run this?
Yes. They need:
  1. Their own AWS account
  2. Local credentials configured (e.g. `aws configure`)
  3. Permissions:
     * For `pulumi up`: permissions to create/manage SQS queues and policies
     * For running apps:
       *  Producer: `sqs:SendMessage`, `sqs:GetQueueAttributes`
       *  Consumer: `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:ChangeMessageVisibility`, `sqs:GetQueueAttributes`
      
Fastest (but not least privilege): attach AWS managed policy **AmazonSQSFullAccess** to the IAM user.

For stricter setups, use a least-privilege policy scoped to your queue ARN(s).

## Cleanup (cost control)

Destroy AWS resources when you are done:

```powershell
pulumi -C infra destroy --stack sandbox
```

## Common issues
### Missing `SQS_QUEUE_URL`
Error example: `"Missing environment variable SQS_QUEUE_URL"`

Fix:

* Set `SQS_QUEUE_URL` in the same terminal that starts the process
* Or set it via `launchSettings.json` for the project run profile

### Pulumi `chdir infra` error
Error example: `error: chdir infra: The system cannot find the file specified.`

Cause:
* Running `pulumi -C infra ...` while your current directory is already `infra/`

Fix:
* From `infra/`: run `pulumi ...` (without `-C infra`)
* From repo root: `run pulumi -C infra ...`

### AWS credentials not resolved
If apps fail with credential resolution errors:
* Ensure `aws sts get-caller-identity` works
* Ensure region is set correctly (e.g. `eu-north-1`)
* Restart terminals/IDE if you changed credentials

## Suggested next steps 
* Containerize services (Docker) and run in ECS/Fargate
* Add observability (structured logging + OpenTelemetry)
* Replace local SQLite with a shared store (e.g. DynamoDB) for multi-instance idempotency
* Add CI/CD (GitHub Actions) for build/test and Pulumi deploy
