"""DynamoDB JobsTable Construct."""
from aws_cdk import RemovalPolicy
from aws_cdk import aws_dynamodb as dynamodb
from constructs import Construct


class JobsTable(Construct):
    """DynamoDB table for job and task management with sparse GSIs for status tracking."""

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        removal_policy: RemovalPolicy = RemovalPolicy.DESTROY
    ) -> None:
        super().__init__(scope, construct_id)

        self.table = dynamodb.Table(
            self, "Table",
            partition_key=dynamodb.Attribute(
                name="JobId",
                type=dynamodb.AttributeType.STRING
            ),
            sort_key=dynamodb.Attribute(
                name="TaskId",
                type=dynamodb.AttributeType.STRING
            ),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            stream=dynamodb.StreamViewType.NEW_AND_OLD_IMAGES,
            removal_policy=removal_policy
        )

        # GSI-New: Sparse index for tasks with Status_New
        self.table.add_global_secondary_index(
            index_name="GSI-New",
            partition_key=dynamodb.Attribute(
                name="JobId",
                type=dynamodb.AttributeType.STRING
            ),
            sort_key=dynamodb.Attribute(
                name="Status_New",
                type=dynamodb.AttributeType.STRING
            ),
            projection_type=dynamodb.ProjectionType.ALL
        )

        # GSI-Waiting: Sparse index for tasks with Status_Waiting
        self.table.add_global_secondary_index(
            index_name="GSI-Waiting",
            partition_key=dynamodb.Attribute(
                name="JobId",
                type=dynamodb.AttributeType.STRING
            ),
            sort_key=dynamodb.Attribute(
                name="Status_Waiting",
                type=dynamodb.AttributeType.STRING
            ),
            projection_type=dynamodb.ProjectionType.ALL
        )

        # GSI-Submitted: Sparse index for tasks with Status_Submitted
        self.table.add_global_secondary_index(
            index_name="GSI-Submitted",
            partition_key=dynamodb.Attribute(
                name="JobId",
                type=dynamodb.AttributeType.STRING
            ),
            sort_key=dynamodb.Attribute(
                name="Status_Submitted",
                type=dynamodb.AttributeType.STRING
            ),
            projection_type=dynamodb.ProjectionType.ALL
        )

        # GSI-Running: Sparse index for tasks with Status_Running
        self.table.add_global_secondary_index(
            index_name="GSI-Running",
            partition_key=dynamodb.Attribute(
                name="JobId",
                type=dynamodb.AttributeType.STRING
            ),
            sort_key=dynamodb.Attribute(
                name="Status_Running",
                type=dynamodb.AttributeType.STRING
            ),
            projection_type=dynamodb.ProjectionType.ALL
        )

        # GSI-Complete: Sparse index for tasks with Status_Complete
        self.table.add_global_secondary_index(
            index_name="GSI-Complete",
            partition_key=dynamodb.Attribute(
                name="JobId",
                type=dynamodb.AttributeType.STRING
            ),
            sort_key=dynamodb.Attribute(
                name="Status_Complete",
                type=dynamodb.AttributeType.STRING
            ),
            projection_type=dynamodb.ProjectionType.ALL
        )

        # Export table properties
        self.table_name = self.table.table_name
        self.table_arn = self.table.table_arn
        self.table_stream_arn = self.table.table_stream_arn
