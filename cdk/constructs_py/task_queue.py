"""SQS Task Queue Construct."""
from aws_cdk import Duration, RemovalPolicy
from aws_cdk import aws_sqs as sqs
from constructs import Construct


class TaskQueue(Construct):
    """SQS queue for task distribution with DLQ and long polling."""

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        removal_policy: RemovalPolicy = RemovalPolicy.DESTROY
    ) -> None:
        super().__init__(scope, construct_id)

        # Get configuration from context with defaults
        visibility_timeout_seconds = self.node.try_get_context("scaler:sqsVisibilityTimeoutSeconds") or 900
        max_receive_count = self.node.try_get_context("scaler:sqsMaxReceiveCount") or 3

        # Create dead letter queue with 14-day retention
        self.dead_letter_queue = sqs.Queue(
            self, "DeadLetterQueue",
            retention_period=Duration.days(14),
            removal_policy=removal_policy
        )

        # Create main queue as standard queue (not FIFO)
        self.queue = sqs.Queue(
            self, "Queue",
            visibility_timeout=Duration.seconds(visibility_timeout_seconds),
            retention_period=Duration.days(14),
            receive_message_wait_time=Duration.seconds(20),  # Long polling
            dead_letter_queue=sqs.DeadLetterQueue(
                queue=self.dead_letter_queue,
                max_receive_count=max_receive_count
            ),
            removal_policy=removal_policy
        )

        # Export queue properties
        self.queue_url = self.queue.queue_url
        self.queue_arn = self.queue.queue_arn
