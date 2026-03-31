"""Scaler Framework Stack - Main CDK stack assembling all constructs."""
from aws_cdk import CfnOutput, RemovalPolicy, Stack
from constructs import Construct

from constructs_py.jobs_table import JobsTable
from constructs_py.task_queue import TaskQueue
from constructs_py.submitter_lambda import SubmitterLambda
from constructs_py.event_pipe import EventPipe
from constructs_py.job_api import JobApi
from constructs_py.worker_cluster import WorkerCluster


class ScalerStack(Stack):
    """
    Scaler Framework Stack.

    Main CDK stack that assembles all constructs for the serverless auto-scaling framework.

    Requirements:
    - NFR-7.1: CDK stack SHALL output API Gateway endpoint URL
    - NFR-7.2: CDK stack SHALL output JobsTable name
    - NFR-7.3: CDK stack SHALL output SQS Queue URL
    - NFR-7.4: CDK stack SHALL output ECS Cluster ARN
    """

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # Instantiate JobsTable construct
        self.jobs_table = JobsTable(
            self, "JobsTable",
            removal_policy=RemovalPolicy.DESTROY
        )

        # Instantiate TaskQueue construct
        self.task_queue = TaskQueue(
            self, "TaskQueue",
            removal_policy=RemovalPolicy.DESTROY
        )

        # Instantiate SubmitterLambda construct with table and queue references
        self.submitter_lambda = SubmitterLambda(
            self, "SubmitterLambda",
            jobs_table=self.jobs_table.table,
            task_queue=self.task_queue.queue
        )

        # Instantiate EventPipe construct with stream and Lambda references
        self.event_pipe = EventPipe(
            self, "EventPipe",
            table_stream_arn=self.jobs_table.table_stream_arn,
            submitter_lambda=self.submitter_lambda.function
        )

        # Instantiate JobApi construct with table reference
        self.job_api = JobApi(
            self, "JobApi",
            jobs_table=self.jobs_table.table
        )

        # Instantiate WorkerCluster construct with table and queue references
        self.worker_cluster = WorkerCluster(
            self, "WorkerCluster",
            jobs_table=self.jobs_table,
            task_queue=self.task_queue
        )

        # Add CfnOutput for API Gateway endpoint URL (NFR-7.1)
        CfnOutput(
            self, "ApiEndpoint",
            value=self.job_api.api_endpoint,
            description="API Gateway endpoint URL for Job Management API",
            export_name=f"{self.stack_name}-ApiEndpoint"
        )

        # Add CfnOutput for JobsTable name (NFR-7.2)
        CfnOutput(
            self, "JobsTableName",
            value=self.jobs_table.table_name,
            description="DynamoDB JobsTable name",
            export_name=f"{self.stack_name}-JobsTableName"
        )

        # Add CfnOutput for SQS Queue URL (NFR-7.3)
        CfnOutput(
            self, "TaskQueueUrl",
            value=self.task_queue.queue_url,
            description="SQS Task Queue URL",
            export_name=f"{self.stack_name}-TaskQueueUrl"
        )

        # Add CfnOutput for ECS Cluster ARN (NFR-7.4)
        CfnOutput(
            self, "WorkerClusterArn",
            value=self.worker_cluster.cluster_arn,
            description="ECS Fargate Cluster ARN",
            export_name=f"{self.stack_name}-WorkerClusterArn"
        )
