"""Worker Cluster Construct."""
from aws_cdk import Duration, RemovalPolicy, Stack
from aws_cdk import aws_applicationautoscaling as appscaling
from aws_cdk import aws_cloudwatch as cloudwatch
from aws_cdk import aws_codebuild as codebuild
from aws_cdk import aws_ec2 as ec2
from aws_cdk import aws_ecr as ecr
from aws_cdk import aws_ecs as ecs
from aws_cdk import aws_iam as iam
from aws_cdk import aws_logs as logs
from aws_cdk import aws_s3 as s3
from aws_cdk import aws_s3_deployment as s3deploy
from aws_cdk import custom_resources as cr
from constructs import Construct

from .jobs_table import JobsTable
from .task_queue import TaskQueue


class WorkerCluster(Construct):
    """
    Worker Cluster Construct.

    ECS Fargate cluster with auto-scaling based on SQS queue depth.
    Uses CodeBuild to build and push Docker images to ECR.
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        jobs_table: JobsTable,
        task_queue: TaskQueue,
        removal_policy: RemovalPolicy = RemovalPolicy.DESTROY
    ) -> None:
        super().__init__(scope, construct_id)

        # Get configuration from context with defaults
        max_capacity = self.node.try_get_context("scaler:maxContainers") or 10
        task_cpu = self.node.try_get_context("scaler:taskCpu") or 256
        task_memory = self.node.try_get_context("scaler:taskMemory") or 512
        target_messages_per_task = self.node.try_get_context("scaler:targetMessagesPerTask") or 10
        scale_in_cooldown = self.node.try_get_context("scaler:scaleInCooldown") or 300
        scale_out_cooldown = self.node.try_get_context("scaler:scaleOutCooldown") or 60

        # Create VPC with public subnets for Fargate tasks
        vpc = ec2.Vpc(
            self, "Vpc",
            max_azs=2,
            nat_gateways=0,
            subnet_configuration=[
                ec2.SubnetConfiguration(
                    name="Public",
                    subnet_type=ec2.SubnetType.PUBLIC,
                    cidr_mask=24
                )
            ]
        )

        # Create ECS Cluster with Fargate capacity provider and Container Insights
        self.cluster = ecs.Cluster(
            self, "Cluster",
            vpc=vpc,
            container_insights=True,
            enable_fargate_capacity_providers=True
        )

        # Export cluster ARN
        self.cluster_arn = self.cluster.cluster_arn

        # Create task execution role
        execution_role = iam.Role(
            self, "ExecutionRole",
            assumed_by=iam.ServicePrincipal("ecs-tasks.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AmazonECSTaskExecutionRolePolicy"
                )
            ]
        )

        # Create task role
        task_role = iam.Role(
            self, "TaskRole",
            assumed_by=iam.ServicePrincipal("ecs-tasks.amazonaws.com")
        )

        # Grant task role DynamoDB read/write permissions
        jobs_table.table.grant_read_write_data(task_role)

        # Grant task role SQS receive/delete permissions
        task_queue.queue.grant_consume_messages(task_role)

        # Create CloudWatch log group
        log_group = logs.LogGroup(
            self, "LogGroup",
            retention=logs.RetentionDays.ONE_WEEK,
            removal_policy=removal_policy
        )

        # Create ECR repository
        self.repository = ecr.Repository(
            self, "WorkerRepository",
            repository_name="scaler-worker",
            removal_policy=removal_policy,
            empty_on_delete=True,
            image_scan_on_push=True
        )

        # Create S3 bucket for worker source code
        source_bucket = s3.Bucket(
            self, "WorkerSourceBucket",
            removal_policy=RemovalPolicy.DESTROY,
            auto_delete_objects=True
        )

        # Upload worker source code to S3
        source_deployment = s3deploy.BucketDeployment(
            self, "WorkerSourceDeployment",
            sources=[s3deploy.Source.asset("src/worker")],
            destination_bucket=source_bucket,
            destination_key_prefix="worker-source"
        )

        # Create CodeBuild project
        self.codebuild_project = codebuild.Project(
            self, "WorkerBuildProject",
            project_name="scaler-worker-build",
            description="Builds and pushes the scaler worker Docker image to ECR",
            source=codebuild.Source.s3(
                bucket=source_bucket,
                path="worker-source/"
            ),
            environment=codebuild.BuildEnvironment(
                build_image=codebuild.LinuxBuildImage.STANDARD_7_0,
                privileged=True
            ),
            environment_variables={
                "AWS_ACCOUNT_ID": codebuild.BuildEnvironmentVariable(
                    value=Stack.of(self).account
                ),
                "AWS_REGION": codebuild.BuildEnvironmentVariable(
                    value=Stack.of(self).region
                ),
                "ECR_REPO_URI": codebuild.BuildEnvironmentVariable(
                    value=self.repository.repository_uri
                )
            },
            build_spec=codebuild.BuildSpec.from_object({
                "version": "0.2",
                "phases": {
                    "pre_build": {
                        "commands": [
                            "echo Logging in to Amazon ECR...",
                            "aws ecr get-login-password --region $AWS_REGION | docker login --username AWS --password-stdin $AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com"
                        ]
                    },
                    "build": {
                        "commands": [
                            "echo Building the Docker image...",
                            "docker build -t $ECR_REPO_URI:latest .",
                            "docker tag $ECR_REPO_URI:latest $ECR_REPO_URI:$CODEBUILD_BUILD_NUMBER"
                        ]
                    },
                    "post_build": {
                        "commands": [
                            "echo Pushing the Docker image...",
                            "docker push $ECR_REPO_URI:latest",
                            "docker push $ECR_REPO_URI:$CODEBUILD_BUILD_NUMBER",
                            "echo Build completed on `date`"
                        ]
                    }
                }
            })
        )

        # Grant CodeBuild permission to push to ECR and read from S3
        self.repository.grant_pull_push(self.codebuild_project)
        source_bucket.grant_read(self.codebuild_project)

        # Custom resource to trigger CodeBuild during deployment
        trigger_build = cr.AwsCustomResource(
            self, "TriggerBuild",
            on_create=cr.AwsSdkCall(
                service="CodeBuild",
                action="startBuild",
                parameters={"projectName": self.codebuild_project.project_name},
                physical_resource_id=cr.PhysicalResourceId.of(str(id(self)))
            ),
            on_update=cr.AwsSdkCall(
                service="CodeBuild",
                action="startBuild",
                parameters={"projectName": self.codebuild_project.project_name},
                physical_resource_id=cr.PhysicalResourceId.of(str(id(self)) + "-update")
            ),
            policy=cr.AwsCustomResourcePolicy.from_statements([
                iam.PolicyStatement(
                    actions=["codebuild:StartBuild"],
                    resources=[self.codebuild_project.project_arn]
                )
            ])
        )

        # Ensure build is triggered after source is uploaded
        trigger_build.node.add_dependency(source_deployment)
        trigger_build.node.add_dependency(self.codebuild_project)

        # Create Fargate task definition
        self.task_definition = ecs.FargateTaskDefinition(
            self, "TaskDefinition",
            cpu=task_cpu,
            memory_limit_mib=task_memory,
            execution_role=execution_role,
            task_role=task_role
        )

        # Add container using ECR repository image
        self.task_definition.add_container(
            "Worker",
            image=ecs.ContainerImage.from_ecr_repository(self.repository, "latest"),
            logging=ecs.LogDrivers.aws_logs(
                stream_prefix="worker",
                log_group=log_group
            ),
            environment={
                "TABLE_NAME": jobs_table.table_name,
                "QUEUE_URL": task_queue.queue_url
            }
        )

        # Create Fargate service with desired count 0
        self.service = ecs.FargateService(
            self, "Service",
            cluster=self.cluster,
            task_definition=self.task_definition,
            desired_count=0,
            assign_public_ip=True,
            capacity_provider_strategies=[
                ecs.CapacityProviderStrategy(
                    capacity_provider="FARGATE",
                    weight=1
                )
            ],
            vpc_subnets=ec2.SubnetSelection(
                subnet_type=ec2.SubnetType.PUBLIC
            )
        )

        # Configure target tracking auto-scaling
        scalable_target = appscaling.ScalableTarget(
            self, "ScalableTarget",
            service_namespace=appscaling.ServiceNamespace.ECS,
            resource_id=f"service/{self.cluster.cluster_name}/{self.service.service_name}",
            scalable_dimension="ecs:service:DesiredCount",
            min_capacity=0,
            max_capacity=max_capacity
        )

        # Create custom metric for SQS queue depth
        queue_depth_metric = cloudwatch.Metric(
            namespace="AWS/SQS",
            metric_name="ApproximateNumberOfMessagesVisible",
            dimensions_map={"QueueName": task_queue.queue.queue_name},
            statistic="Average",
            period=Duration.minutes(1)
        )

        # Configure target tracking scaling policy
        scalable_target.scale_to_track_metric(
            "QueueDepthScaling",
            target_value=target_messages_per_task,
            custom_metric=queue_depth_metric,
            scale_in_cooldown=Duration.seconds(scale_in_cooldown),
            scale_out_cooldown=Duration.seconds(scale_out_cooldown)
        )

        # Ensure service depends on scalable target
        scalable_target.node.add_dependency(self.service)
