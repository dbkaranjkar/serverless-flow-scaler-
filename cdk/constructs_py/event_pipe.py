"""EventBridge Pipes Construct."""
import json
from aws_cdk import Names
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_pipes as pipes
from constructs import Construct


class EventPipe(Construct):
    """
    EventBridge Pipes Construct.

    Connects DynamoDB Streams to the Submitter Lambda with filtering.
    Replaces the traditional Message Router Lambda pattern.

    Requirements:
    - NFR-3.1: EventBridge Pipes SHALL replace Message Router Lambda
    - NFR-3.2: Pipes SHALL filter for task status attribute changes
    - NFR-3.3: Pipes SHALL filter out header row updates
    - FR-2.4: System SHALL trigger state transitions via DynamoDB Streams and EventBridge Pipes
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        table_stream_arn: str,
        submitter_lambda: lambda_.IFunction
    ) -> None:
        super().__init__(scope, construct_id)

        # Create IAM role for EventBridge Pipes
        self.pipe_role = iam.Role(
            self, "PipeRole",
            assumed_by=iam.ServicePrincipal("pipes.amazonaws.com"),
            description="IAM role for EventBridge Pipe to read DynamoDB Streams and invoke Submitter Lambda"
        )

        # Grant DynamoDB Streams read permissions
        self.pipe_role.add_to_policy(iam.PolicyStatement(
            effect=iam.Effect.ALLOW,
            actions=[
                "dynamodb:DescribeStream",
                "dynamodb:GetRecords",
                "dynamodb:GetShardIterator",
                "dynamodb:ListStreams"
            ],
            resources=[table_stream_arn]
        ))

        # Grant Lambda invoke permissions
        self.pipe_role.add_to_policy(iam.PolicyStatement(
            effect=iam.Effect.ALLOW,
            actions=["lambda:InvokeFunction"],
            resources=[submitter_lambda.function_arn]
        ))

        # Filter pattern to:
        # 1. Only process MODIFY and INSERT events
        # 2. Exclude HEADER rows (TaskId != "HEADER")
        # 3. Filter for status attribute changes
        filter_pattern = {
            "filters": [
                {
                    "pattern": json.dumps({
                        "eventName": ["MODIFY", "INSERT"],
                        "dynamodb": {
                            "Keys": {
                                "TaskId": {
                                    "S": [{"anything-but": "HEADER"}]
                                }
                            },
                            "NewImage": {
                                "$or": [
                                    {"Status_New": {"S": [{"exists": True}]}},
                                    {"Status_Submitted": {"S": [{"exists": True}]}},
                                    {"Status_Running": {"S": [{"exists": True}]}},
                                    {"Status_Complete": {"S": [{"exists": True}]}}
                                ]
                            }
                        }
                    })
                }
            ]
        }

        # Create EventBridge Pipe
        self.pipe = pipes.CfnPipe(
            self, "Pipe",
            name=f"{Names.unique_id(self)}-TaskStatusPipe",
            role_arn=self.pipe_role.role_arn,
            source=table_stream_arn,
            source_parameters=pipes.CfnPipe.PipeSourceParametersProperty(
                dynamo_db_stream_parameters=pipes.CfnPipe.PipeSourceDynamoDBStreamParametersProperty(
                    starting_position="LATEST",
                    batch_size=10,
                    maximum_batching_window_in_seconds=1
                ),
                filter_criteria=pipes.CfnPipe.FilterCriteriaProperty(
                    filters=[
                        pipes.CfnPipe.FilterProperty(pattern=f["pattern"])
                        for f in filter_pattern["filters"]
                    ]
                )
            ),
            target=submitter_lambda.function_arn,
            target_parameters=pipes.CfnPipe.PipeTargetParametersProperty(
                lambda_function_parameters=pipes.CfnPipe.PipeTargetLambdaFunctionParametersProperty(
                    invocation_type="REQUEST_RESPONSE"
                )
            )
        )
