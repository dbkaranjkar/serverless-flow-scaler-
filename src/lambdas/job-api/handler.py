"""
Job API Lambda Handler

Provides REST API endpoints for job management:
- POST /jobs: Create new jobs with task definitions
- GET /jobs/{jobId}: Retrieve job status and task summary counts
- GET /jobs: List all jobs with their status
"""

import json
import os
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

import boto3
from aws_lambda_powertools import Logger, Tracer
from aws_lambda_powertools.utilities.typing import LambdaContext
from botocore.exceptions import ClientError

# Initialize Powertools
logger = Logger()
tracer = Tracer()

# Initialize AWS clients
dynamodb = boto3.resource("dynamodb")

# Environment variables
TABLE_NAME = os.environ.get("TABLE_NAME", "")

# Get table reference
table = dynamodb.Table(TABLE_NAME) if TABLE_NAME else None

# Default configuration values
DEFAULT_SQS_SUBMIT_LIMIT = 50
DEFAULT_MAX_CONTAINERS = 10
DEFAULT_PHASE = "default"


class DecimalEncoder(json.JSONEncoder):
    """JSON encoder that handles Decimal types from DynamoDB."""

    def default(self, obj: Any) -> Any:
        if isinstance(obj, Decimal):
            if obj % 1 == 0:
                return int(obj)
            return float(obj)
        return super().default(obj)


def json_response(status_code: int, body: dict[str, Any]) -> dict[str, Any]:
    """Create a standardized API Gateway response."""
    return {
        "statusCode": status_code,
        "headers": {
            "Content-Type": "application/json",
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Headers": "Content-Type",
            "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
        },
        "body": json.dumps(body, cls=DecimalEncoder),
    }


def get_current_timestamp() -> str:
    """Return current UTC timestamp in ISO format."""
    return datetime.now(timezone.utc).isoformat()


class ValidationError(Exception):
    """Custom exception for input validation errors."""

    def __init__(self, message: str, field: str | None = None):
        self.message = message
        self.field = field
        super().__init__(message)


def validate_job_creation_payload(body: dict[str, Any]) -> None:
    """
    Validate the job creation payload.

    Args:
        body: Request body to validate

    Raises:
        ValidationError: If validation fails
    """
    # jobName is required
    if "jobName" not in body:
        raise ValidationError("jobName is required", "jobName")

    if not isinstance(body["jobName"], str) or not body["jobName"].strip():
        raise ValidationError("jobName must be a non-empty string", "jobName")

    # tasks is required and must be a non-empty list
    if "tasks" not in body:
        raise ValidationError("tasks is required", "tasks")

    if not isinstance(body["tasks"], list):
        raise ValidationError("tasks must be an array", "tasks")

    if len(body["tasks"]) == 0:
        raise ValidationError("tasks must contain at least one task", "tasks")

    # Validate optional sqsSubmitLimit
    if "sqsSubmitLimit" in body:
        limit = body["sqsSubmitLimit"]
        if not isinstance(limit, int) or limit < 1:
            raise ValidationError(
                "sqsSubmitLimit must be a positive integer", "sqsSubmitLimit"
            )

    # Validate optional maxContainers
    if "maxContainers" in body:
        max_containers = body["maxContainers"]
        if not isinstance(max_containers, int) or max_containers < 1:
            raise ValidationError(
                "maxContainers must be a positive integer", "maxContainers"
            )

    # Validate optional phases
    if "phases" in body:
        phases = body["phases"]
        if not isinstance(phases, list) or len(phases) == 0:
            raise ValidationError("phases must be a non-empty array", "phases")
        for i, phase in enumerate(phases):
            if not isinstance(phase, str) or not phase.strip():
                raise ValidationError(
                    f"phases[{i}] must be a non-empty string", "phases"
                )

    # Validate each task
    phases = body.get("phases", [DEFAULT_PHASE])
    for i, task in enumerate(body["tasks"]):
        if not isinstance(task, dict):
            raise ValidationError(f"tasks[{i}] must be an object", "tasks")

        # Validate task phase if provided
        if "phase" in task:
            if task["phase"] not in phases:
                raise ValidationError(
                    f"tasks[{i}].phase '{task['phase']}' is not in phases list",
                    "tasks",
                )

        # Validate payload if provided
        if "payload" in task and not isinstance(task["payload"], dict):
            raise ValidationError(f"tasks[{i}].payload must be an object", "tasks")


@tracer.capture_method
def create_job(body: dict[str, Any]) -> dict[str, Any]:
    """
    Create a new job with header row and task rows.

    Args:
        body: Request body containing job configuration and tasks

    Returns:
        Response with jobId and taskCount
    """
    # Validate input
    validate_job_creation_payload(body)

    job_id = str(uuid.uuid4())
    timestamp = get_current_timestamp()

    # Extract configuration with defaults
    job_name = body["jobName"].strip()
    phases = body.get("phases", [DEFAULT_PHASE])
    current_phase = phases[0]
    sqs_submit_limit = body.get("sqsSubmitLimit", DEFAULT_SQS_SUBMIT_LIMIT)
    max_containers = body.get("maxContainers", DEFAULT_MAX_CONTAINERS)

    # Create header row
    header_item = {
        "JobId": job_id,
        "TaskId": "HEADER",
        "JobName": job_name,
        "Phases": phases,
        "CurrentPhase": current_phase,
        "SqsSubmitLimit": sqs_submit_limit,
        "MaxContainers": max_containers,
        "Status": "ACTIVE",
        "CreatedAt": timestamp,
        "UpdatedAt": timestamp,
    }

    # Create task rows with Status_New
    task_items = []
    for task in body["tasks"]:
        task_phase = task.get("phase", current_phase)
        task_payload = task.get("payload", {})

        task_item = {
            "JobId": job_id,
            "TaskId": str(uuid.uuid4()),
            "Phase": task_phase,
            "TaskPayload": task_payload,
            "Status_New": timestamp,
            "CreatedAt": timestamp,
            "UpdatedAt": timestamp,
        }
        task_items.append(task_item)

    # Batch write items
    _batch_write_items(header_item, task_items)

    logger.info(
        "Job created",
        job_id=job_id,
        job_name=job_name,
        task_count=len(task_items),
        phases=phases,
    )

    return {"jobId": job_id, "taskCount": len(task_items)}


@tracer.capture_method
def _batch_write_items(header_item: dict[str, Any], task_items: list[dict[str, Any]]) -> None:
    """
    Batch write header and task items to DynamoDB.

    Args:
        header_item: Job header item
        task_items: List of task items
    """
    # Combine all items
    all_items = [header_item] + task_items

    # DynamoDB batch_write_item supports max 25 items per request
    batch_size = 25

    for i in range(0, len(all_items), batch_size):
        batch = all_items[i : i + batch_size]
        request_items = {
            TABLE_NAME: [{"PutRequest": {"Item": item}} for item in batch]
        }

        # Handle unprocessed items with retry
        while request_items:
            response = dynamodb.meta.client.batch_write_item(RequestItems=request_items)
            request_items = response.get("UnprocessedItems", {})

            if request_items:
                logger.warning(
                    "Retrying unprocessed items",
                    count=len(request_items.get(TABLE_NAME, [])),
                )


@tracer.capture_method
def get_job(job_id: str) -> dict[str, Any]:
    """
    Get job details including task status counts.

    Args:
        job_id: The job identifier

    Returns:
        Job details with status counts
    """
    # Get header row
    response = table.get_item(Key={"JobId": job_id, "TaskId": "HEADER"})

    if "Item" not in response:
        raise ValueError(f"Job not found: {job_id}")

    header = response["Item"]

    # Count tasks per status using GSIs
    status_counts = {
        "new": _count_by_gsi(job_id, "GSI-New"),
        "waiting": _count_by_gsi(job_id, "GSI-Waiting"),
        "submitted": _count_by_gsi(job_id, "GSI-Submitted"),
        "running": _count_by_gsi(job_id, "GSI-Running"),
        "complete": _count_by_gsi(job_id, "GSI-Complete"),
    }

    return {
        "jobId": job_id,
        "jobName": header.get("JobName", ""),
        "currentPhase": header.get("CurrentPhase", DEFAULT_PHASE),
        "phases": header.get("Phases", [DEFAULT_PHASE]),
        "status": header.get("Status", "UNKNOWN"),
        "sqsSubmitLimit": header.get("SqsSubmitLimit", DEFAULT_SQS_SUBMIT_LIMIT),
        "maxContainers": header.get("MaxContainers", DEFAULT_MAX_CONTAINERS),
        "taskCounts": status_counts,
        "createdAt": header.get("CreatedAt", ""),
        "updatedAt": header.get("UpdatedAt", ""),
        "completedAt": header.get("CompletedAt"),
    }


@tracer.capture_method
def _count_by_gsi(job_id: str, gsi_name: str) -> int:
    """
    Count items in a GSI for a specific job.

    Args:
        job_id: The job identifier
        gsi_name: Name of the GSI to query

    Returns:
        Count of items
    """
    response = table.query(
        IndexName=gsi_name,
        KeyConditionExpression="JobId = :job_id",
        ExpressionAttributeValues={":job_id": job_id},
        Select="COUNT",
    )
    return response.get("Count", 0)


@tracer.capture_method
def list_jobs() -> list[dict[str, Any]]:
    """
    List all jobs by scanning for HEADER rows.

    Returns:
        List of job summaries
    """
    jobs = []
    last_evaluated_key = None

    while True:
        scan_kwargs = {
            "FilterExpression": "TaskId = :header",
            "ExpressionAttributeValues": {":header": "HEADER"},
            "ProjectionExpression": "JobId, JobName, CurrentPhase, Phases, #s, SqsSubmitLimit, MaxContainers, CreatedAt, UpdatedAt, CompletedAt",
            "ExpressionAttributeNames": {"#s": "Status"},
        }

        if last_evaluated_key:
            scan_kwargs["ExclusiveStartKey"] = last_evaluated_key

        response = table.scan(**scan_kwargs)

        for item in response.get("Items", []):
            jobs.append(_format_job_summary(item))

        last_evaluated_key = response.get("LastEvaluatedKey")
        if not last_evaluated_key:
            break

    # Sort by creation date descending
    jobs.sort(key=lambda x: x.get("createdAt", ""), reverse=True)

    return jobs


def _format_job_summary(item: dict[str, Any]) -> dict[str, Any]:
    """
    Format a job header item as a summary.

    Args:
        item: DynamoDB item

    Returns:
        Formatted job summary
    """
    return {
        "jobId": item.get("JobId", ""),
        "jobName": item.get("JobName", ""),
        "currentPhase": item.get("CurrentPhase", DEFAULT_PHASE),
        "phases": item.get("Phases", [DEFAULT_PHASE]),
        "status": item.get("Status", "UNKNOWN"),
        "sqsSubmitLimit": item.get("SqsSubmitLimit", DEFAULT_SQS_SUBMIT_LIMIT),
        "maxContainers": item.get("MaxContainers", DEFAULT_MAX_CONTAINERS),
        "createdAt": item.get("CreatedAt", ""),
        "updatedAt": item.get("UpdatedAt", ""),
        "completedAt": item.get("CompletedAt"),
    }


def _route_request(
    http_method: str, path: str, path_params: dict[str, str], body: dict[str, Any] | None
) -> dict[str, Any]:
    """
    Route the request to the appropriate handler.

    Args:
        http_method: HTTP method (GET, POST)
        path: Request path
        path_params: Path parameters
        body: Request body (for POST)

    Returns:
        API Gateway response
    """
    # POST /jobs - Create job
    if http_method == "POST" and path in ("/jobs", "/jobs/"):
        if body is None:
            return json_response(400, {"error": "Request body is required"})
        result = create_job(body)
        return json_response(201, result)

    # GET /jobs/{jobId} - Get job details
    if http_method == "GET" and path_params.get("jobId"):
        job_id = path_params["jobId"]
        result = get_job(job_id)
        return json_response(200, result)

    # GET /jobs - List all jobs
    if http_method == "GET" and path in ("/jobs", "/jobs/"):
        result = list_jobs()
        return json_response(200, {"jobs": result})

    # Method not allowed
    return json_response(405, {"error": f"Method {http_method} not allowed for {path}"})


@logger.inject_lambda_context
@tracer.capture_lambda_handler
def handler(event: dict[str, Any], context: LambdaContext) -> dict[str, Any]:
    """
    Main Lambda handler for Job API.

    Routes requests to appropriate handlers based on HTTP method and path.

    Args:
        event: API Gateway event
        context: Lambda context

    Returns:
        API Gateway response
    """
    logger.info("Job API request received", event=event)

    try:
        # Extract request details
        http_method = event.get("httpMethod", "")
        path = event.get("path", "")
        path_params = event.get("pathParameters") or {}

        # Parse body for POST requests
        body = None
        if event.get("body"):
            try:
                body = json.loads(event["body"])
            except json.JSONDecodeError as e:
                logger.warning("Invalid JSON in request body", error=str(e))
                return json_response(400, {"error": "Invalid JSON in request body"})

        # Handle OPTIONS for CORS preflight
        if http_method == "OPTIONS":
            return json_response(200, {})

        # Route the request
        return _route_request(http_method, path, path_params, body)

    except ValidationError as e:
        logger.warning("Validation error", error=e.message, field=e.field)
        error_response = {"error": e.message}
        if e.field:
            error_response["field"] = e.field
        return json_response(400, error_response)

    except ValueError as e:
        # Job not found
        logger.warning("Resource not found", error=str(e))
        return json_response(404, {"error": str(e)})

    except ClientError as e:
        logger.exception("DynamoDB error", error=str(e))
        return json_response(500, {"error": "Internal server error"})

    except Exception as e:
        logger.exception("Unexpected error", error=str(e))
        return json_response(500, {"error": "Internal server error"})
