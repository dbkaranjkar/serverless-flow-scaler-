"""Job API Construct."""
from aws_cdk import Duration, Stack
from aws_cdk import aws_apigateway as apigateway
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_lambda as lambda_
from constructs import Construct


class JobApi(Construct):
    """
    Job API Construct.

    Provides REST API endpoints for job management:
    - POST /jobs: Create new jobs with task definitions
    - GET /jobs: List all jobs with their status
    - GET /jobs/{jobId}: Retrieve job status and task summary counts

    Requirements:
    - NFR-5.1: Runtime SHALL be Python 3.12
    - NFR-5.3: Job API Lambda: 256MB memory, 30s timeout
    - FR-1.1, FR-1.2, FR-1.3: REST API endpoints for job management
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        jobs_table: dynamodb.ITable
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
            code=lambda_.Code.from_asset("src/lambdas/job-api"),
            memory_size=256,
            timeout=Duration.seconds(30),
            layers=[powertools_layer],
            environment={
                "TABLE_NAME": jobs_table.table_name,
                "POWERTOOLS_SERVICE_NAME": "job-api",
                "POWERTOOLS_LOG_LEVEL": "INFO"
            },
            tracing=lambda_.Tracing.ACTIVE
        )

        # Grant DynamoDB read/write permissions for JobsTable
        jobs_table.grant_read_write_data(self.function)

        # Create REST API Gateway
        self.api = apigateway.RestApi(
            self, "Api",
            rest_api_name="Job Management API",
            description="REST API for job management in the Scaler Framework",
            deploy_options=apigateway.StageOptions(
                stage_name="prod",
                tracing_enabled=True
            ),
            default_cors_preflight_options=apigateway.CorsOptions(
                allow_origins=apigateway.Cors.ALL_ORIGINS,
                allow_methods=apigateway.Cors.ALL_METHODS,
                allow_headers=["Content-Type"]
            )
        )

        # Create Lambda integration
        lambda_integration = apigateway.LambdaIntegration(
            self.function,
            request_templates={"application/json": '{ "statusCode": "200" }'}
        )

        # Add /jobs resource
        jobs_resource = self.api.root.add_resource("jobs")

        # POST /jobs - Create new job
        jobs_resource.add_method("POST", lambda_integration)

        # GET /jobs - List all jobs
        jobs_resource.add_method("GET", lambda_integration)

        # Add /jobs/{jobId} resource
        job_id_resource = jobs_resource.add_resource("{jobId}")

        # GET /jobs/{jobId} - Get job details
        job_id_resource.add_method("GET", lambda_integration)

        # Export API endpoint URL
        self.api_endpoint = self.api.url
