using Pulumi;
using Aws = Pulumi.Aws;
using System.Collections.Generic;
using System.Text.Json;

return await Deployment.RunAsync(() =>
{
    var stack = Deployment.Instance.StackName; // "sandbox"
    var project = Deployment.Instance.ProjectName;

    // Tags is good for tracking (cost/ownership/environment)
    var tags = new InputMap<string>
    {
        ["project"] = project,
        ["environment"] = stack,
        ["owner"] = "marcus",
        ["purpose"] = "interview-practice"
    };

    // For quick DLQ-demo: low visibility timeout => quicker retries => quicker DLQ
    const int visibilityTimeoutSeconds = 10;

    // Long polling on queue-level (could also set per ReceiveMessage-call)
    const int receiveWaitTimeSeconds = 10; // max 20 for long polling :contentReference[oaicite:6]{index=6}

    var dlq = new Aws.Sqs.Queue($"billing-dlq-{stack}", new Aws.Sqs.QueueArgs
    {
        Name = $"billing-dlq-{stack}",
        MessageRetentionSeconds = 1209600, // 14 days
        ReceiveWaitTimeSeconds = receiveWaitTimeSeconds,
        VisibilityTimeoutSeconds = visibilityTimeoutSeconds,
        Tags = tags
    });

    var mainQueue = new Aws.Sqs.Queue($"billing-queue-{stack}", new Aws.Sqs.QueueArgs
    {
        Name = $"billing-queue-{stack}",
        MessageRetentionSeconds = 345600, // 4 days
        ReceiveWaitTimeSeconds = receiveWaitTimeSeconds,
        VisibilityTimeoutSeconds = visibilityTimeoutSeconds,
        // SQS DLQ connect via redrive policy: deadLetterTargetArn + maxRecieveCount :contentReference[oaicite:7]{index=7}
        RedrivePolicy = dlq.Arn.Apply(arn =>
            JsonSerializer.Serialize(new
            {
                deadLetterTargetArn = arn,
                maxReceiveCount = 5
            })
        ),
        Tags = tags
    });

    // Export the name of the bucket
    return new Dictionary<string, object?>
    {
        ["QueueUrl"] = mainQueue.Url,
        ["QueueArn"] = mainQueue.Arn,
        ["DlqUrl"] = dlq.Url,
        ["DlqArn"] = dlq.Arn
    };
});
