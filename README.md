# Scaler Framework

A serverless auto-scaling framework for high-throughput batch workloads with per-job flow control and elastic compute.

## Architecture

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│   API Gateway   │────▶│  Job API Lambda │────▶│   JobsTable     │
│   REST API      │     │  (Python 3.12)  │     │   (DynamoDB)    │
└─────────────────┘     └─────────────────┘     └────────┬────────┘
                                                         │
                                                         ▼
                                                ┌─────────────────┐
                                                │  DynamoDB       │
                                                │  Streams        │
                                                └────────┬────────┘
                                                         │
                                                         ▼
                                                ┌─────────────────┐
                                                │  EventBridge    │
                                                │  Pipes          │
                                                └────────┬────────┘
                                                         │
                                                         ▼
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│  Fargate        │◀────│   SQS Queue     │◀────│  Submitter      │
│  Workers        │     │   + DLQ         │     │  Lambda         │
└────────┬────────┘     └─────────────────┘     └─────────────────┘
         │
         └──────────────────────▶ Updates JobsTable (status transitions)
```

## Features

- Per-job flow control with configurable submission limits
- Multi-phase job support with ordered execution
- Dynamic fan-out for child task creation
- Elastic compute with SQS-based auto-scaling
- Event-driven state management via DynamoDB Streams

## Prerequisites

- AWS CLI configured with appropriate credentials
- AWS CDK CLI (`npm install -g aws-cdk`)
- Python 3.12+

## Installation

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements-cdk.txt
pip install -r tests/requirements.txt
```

## Deployment

Bootstrap CDK (first time only):
```bash
cdk bootstrap
```

Deploy the stack:
```bash
cdk deploy
```

The deployment outputs:
- `ApiEndpoint` - API Gateway URL
- `JobsTableName` - DynamoDB table name
- `TaskQueueUrl` - SQS queue URL
- `WorkerClusterArn` - ECS cluster ARN

## Configuration

Configure via `cdk.json` context values:

| Context Key | Default | Description |
|-------------|---------|-------------|
| `scaler:sqsVisibilityTimeoutSeconds` | 900 | SQS visibility timeout |
| `scaler:sqsMaxReceiveCount` | 3 | Max retries before DLQ |
| `scaler:maxContainers` | 10 | Max Fargate tasks |
| `scaler:taskCpu` | 256 | Fargate task CPU units |
| `scaler:taskMemory` | 512 | Fargate task memory (MB) |
| `scaler:targetMessagesPerTask` | 10 | Auto-scaling target |
| `scaler:scaleInCooldown` | 300 | Scale-in cooldown (seconds) |
| `scaler:scaleOutCooldown` | 60 | Scale-out cooldown (seconds) |

## Running Tests

### Unit Tests

```bash
pytest tests/unit/ -v
```

### Integration Tests

```bash
API_ENDPOINT=https://your-api.execute-api.region.amazonaws.com/prod pytest tests/integration/test_e2e.py -v
```

## API Usage

### Create a Job

```bash
curl -s -X POST https://YOUR_API_ENDPOINT/jobs -H "Content-Type: application/json" -d '{"jobName":"my-job","phases":["discover","process"],"tasks":[{"phase":"discover","payload":{"target":"src"}},{"phase":"process","payload":{"action":"transform"}}]}' | jq .
```

### Get Job Status

```bash
curl -s https://YOUR_API_ENDPOINT/jobs/{jobId} | jq .
```

### List All Jobs

```bash
curl -s https://YOUR_API_ENDPOINT/jobs | jq .
```

### Scale Workers

```bash
# Scale up
aws ecs update-service --cluster CLUSTER_ARN --service SERVICE_NAME --desired-count 1 --region us-east-1

# Scale down
aws ecs update-service --cluster CLUSTER_ARN --service SERVICE_NAME --desired-count 0 --region us-east-1
```

## Project Structure

```
├── cdk/
│   ├── app.py                    # CDK app entry point
│   ├── scaler_stack.py           # Main CDK stack
│   └── constructs_py/
│       ├── jobs_table.py         # DynamoDB table + GSIs
│       ├── task_queue.py         # SQS + DLQ
│       ├── submitter_lambda.py   # Flow control Lambda
│       ├── event_pipe.py         # EventBridge Pipe
│       ├── job_api.py            # API Gateway + Lambda
│       └── worker_cluster.py     # ECS Fargate + auto-scaling
├── src/
│   ├── lambdas/
│   │   ├── submitter/            # Submitter Lambda code
│   │   └── job-api/              # Job API Lambda code
│   └── worker/                   # Fargate worker code
├── tests/
│   ├── unit/                     # Unit tests
│   └── integration/              # E2E integration tests
├── cdk.json                      # CDK configuration
└── requirements-cdk.txt          # CDK Python dependencies
```

## License

This project is licensed under the MIT License.
