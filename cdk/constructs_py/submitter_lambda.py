"""Submitter Lambda Construct."""
from aws_cdk import Duration, Stack
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_sqs as sqs
from constructs import Construct


class SubmitterLambda(Construct):
    """
    Submitter Lambda Construct.

    Processes DynamoDB Stream events via EventBridge Pipes to manage task flow control.
    Handles status transitions and submits tasks to SQS while respecting per-job limits.

    Requirements:
    - NFR-5.1: Runtime SHALL be Python 3.12
    - NFR-5.2: Submitter Lambda: 256MB memory, 30s timeout
    - NFR-5.4: Lambdas SHALL use AWS Lambda Powertools for logging and tracing
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        jobs_table: dynamodb.ITable,
        task_queue: sqs.IQueue
    ) -> None:
        super().__init__(scope, construct_id)

        # Using AWS Lambda Powertools layer for dependencies
        powertools_layer = lambda_.LayerVersion.from_layer_version_arn(
            self, "PowertoolsLayer",
            f"arn:aws:lambda:{Stack.of(self).region}:017000801446:layer:AWSLambdaPowertoolsPythonV3-python312-x86_64:7"
        )

        self.function = lambda_.Function(
            self, "Function",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="handler.handler",
            code=lambda_.Code.from_asset("src/lambdas/submitter"),
            memory_size=256,
            timeout=Duration.seconds(30),
            layers=[powertools_layer],
            environment={
                "TABLE_NAME": jobs_table.table_name,
                "QUEUE_URL": task_queue.queue_url,
                "POWERTOOLS_SERVICE_NAME": "submitter",
                "POWERTOOLS_LOG_LEVEL": "INFO"
            },
            tracing=lambda_.Tracing.ACTIVE
        )

        # Grant DynamoDB read/write permissions for JobsTable
        jobs_table.grant_read_write_data(self.function)

        # Grant SQS send message permissions for task queue
        task_queue.grant_send_messages(self.function)

        # Export Lambda function ARN
        self.function_arn = self.function.function_arn
