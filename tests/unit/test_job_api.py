"""
Unit tests for Job API Lambda Handler.

Tests cover:
- POST /jobs creates header and task rows
- POST /jobs validates required fields
- GET /jobs/{jobId} returns correct status counts
- GET /jobs returns all jobs
- 404 returned for non-existent job
"""

import json
import os
from datetime import datetime, timezone
from unittest.mock import MagicMock

import boto3
import pytest
from moto import mock_aws


# Set environment variables before importing handler
os.environ["TABLE_NAME"] = "test-jobs-table"
os.environ["POWERTOOLS_SERVICE_NAME"] = "test-job-api"
os.environ["POWERTOOLS_TRACE_DISABLED"] = "true"


@pytest.fixture
def aws_credentials():
    """Mock AWS credentials for moto."""
    os.environ["AWS_ACCESS_KEY_ID"] = "testing"
    os.environ["AWS_SECRET_ACCESS_KEY"] = "testing"
    os.environ["AWS_SECURITY_TOKEN"] = "testing"
    os.environ["AWS_SESSION_TOKEN"] = "testing"
    os.environ["AWS_DEFAULT_REGION"] = "us-east-1"


def create_dynamodb_table(dynamodb):
    """Create a mock DynamoDB table with GSIs."""
    table = dynamodb.create_table(
        TableName="test-jobs-table",
        KeySchema=[
            {"AttributeName": "JobId", "KeyType": "HASH"},
            {"AttributeName": "TaskId", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "JobId", "AttributeType": "S"},
            {"AttributeName": "TaskId", "AttributeType": "S"},
            {"AttributeName": "Status_New", "AttributeType": "S"},
            {"AttributeName": "Status_Waiting", "AttributeType": "S"},
            {"AttributeName": "Status_Submitted", "AttributeType": "S"},
            {"AttributeName": "Status_Running", "AttributeType": "S"},
            {"AttributeName": "Status_Complete", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "GSI-New",
                "KeySchema": [
                    {"AttributeName": "JobId", "KeyType": "HASH"},
                    {"AttributeName": "Status_New", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
            {
                "IndexName": "GSI-Waiting",
                "KeySchema": [
                    {"AttributeName": "JobId", "KeyType": "HASH"},
                    {"AttributeName": "Status_Waiting", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
            {
                "IndexName": "GSI-Submitted",
                "KeySchema": [
                    {"AttributeName": "JobId", "KeyType": "HASH"},
                    {"AttributeName": "Status_Submitted", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
            {
                "IndexName": "GSI-Running",
                "KeySchema": [
                    {"AttributeName": "JobId", "KeyType": "HASH"},
                    {"AttributeName": "Status_Running", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
            {
                "IndexName": "GSI-Complete",
                "KeySchema": [
                    {"AttributeName": "JobId", "KeyType": "HASH"},
                    {"AttributeName": "Status_Complete", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    table.wait_until_exists()
    return table


@pytest.fixture
def mock_dynamodb(aws_credentials):
    """Create mock DynamoDB table."""
    with mock_aws():
        dynamodb = boto3.resource("dynamodb", region_name="us-east-1")
        table = create_dynamodb_table(dynamodb)
        yield {"table": table, "dynamodb": dynamodb}


def setup_handler_module():
    """Import and reinitialize handler module with mock AWS clients."""
    import importlib.util
    import sys
    
    # Load the module from the hyphenated directory path
    spec = importlib.util.spec_from_file_location(
        "job_api_handler",
        "src/lambdas/job-api/handler.py"
    )
    handler_module = importlib.util.module_from_spec(spec)
    sys.modules["job_api_handler"] = handler_module
    spec.loader.exec_module(handler_module)
    
    # Reinitialize with mock AWS clients
    handler_module.dynamodb = boto3.resource("dynamodb", region_name="us-east-1")
    handler_module.table = handler_module.dynamodb.Table("test-jobs-table")
    return handler_module


def create_api_event(
    http_method: str,
    path: str,
    body: dict = None,
    path_params: dict = None,
) -> dict:
    """Create a mock API Gateway event."""
    event = {
        "httpMethod": http_method,
        "path": path,
        "pathParameters": path_params,
        "body": json.dumps(body) if body else None,
        "headers": {"Content-Type": "application/json"},
        "requestContext": {"requestId": "test-request-id"},
    }
    return event


def create_mock_context():
    """Create a mock Lambda context."""
    mock_context = MagicMock()
    mock_context.function_name = "test-job-api"
    mock_context.memory_limit_in_mb = 256
    mock_context.invoked_function_arn = "arn:aws:lambda:us-east-1:123456789012:function:test"
    mock_context.aws_request_id = "test-request-id"
    return mock_context


def create_job_header(table, job_id: str, job_name: str = "Test Job",
                      phases: list = None, current_phase: str = "default",
                      status: str = "ACTIVE"):
    """Helper to create a job header row."""
    if phases is None:
        phases = ["default"]
    timestamp = datetime.now(timezone.utc).isoformat()
    table.put_item(
        Item={
            "JobId": job_id,
            "TaskId": "HEADER",
            "JobName": job_name,
            "SqsSubmitLimit": 50,
            "MaxContainers": 10,
            "Phases": phases,
            "CurrentPhase": current_phase,
            "Status": status,
            "CreatedAt": timestamp,
            "UpdatedAt": timestamp,
        }
    )


def create_task(table, job_id: str, task_id: str, status: str,
                phase: str = "default"):
    """Helper to create a task row with a specific status."""
    timestamp = datetime.now(timezone.utc).isoformat()
    item = {
        "JobId": job_id,
        "TaskId": task_id,
        "Phase": phase,
        "TaskPayload": {"data": "test"},
        "CreatedAt": timestamp,
        "UpdatedAt": timestamp,
    }
    status_attr = f"Status_{status}"
    item[status_attr] = timestamp
    table.put_item(Item=item)


class TestPostJobsCreatesHeaderAndTaskRows:
    """Test: POST /jobs creates header and task rows."""

    def test_create_job_creates_header_row(self, mock_dynamodb):
        """POST /jobs should create a HEADER row with job metadata."""
        table = mock_dynamodb["table"]
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="POST",
            path="/jobs",
            body={
                "jobName": "My Test Job",
                "tasks": [{"payload": {"key": "value"}}],
            },
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 201
        body = json.loads(response["body"])
        job_id = body["jobId"]

        # Verify header row exists
        header = table.get_item(Key={"JobId": job_id, "TaskId": "HEADER"})
        assert "Item" in header
        assert header["Item"]["JobName"] == "My Test Job"
        assert header["Item"]["Status"] == "ACTIVE"
        assert header["Item"]["CurrentPhase"] == "default"
        assert header["Item"]["Phases"] == ["default"]

    def test_create_job_creates_task_rows_with_status_new(self, mock_dynamodb):
        """POST /jobs should create task rows with Status_New attribute."""
        table = mock_dynamodb["table"]
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="POST",
            path="/jobs",
            body={
                "jobName": "Task Test Job",
                "tasks": [
                    {"payload": {"task": 1}},
                    {"payload": {"task": 2}},
                    {"payload": {"task": 3}},
                ],
            },
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 201
        body = json.loads(response["body"])
        job_id = body["jobId"]
        assert body["taskCount"] == 3

        # Query all items for this job
        items = table.query(
            KeyConditionExpression="JobId = :job_id",
            ExpressionAttributeValues={":job_id": job_id},
        )["Items"]

        # Should have 1 header + 3 tasks
        assert len(items) == 4

        # Verify task rows have Status_New
        task_items = [i for i in items if i["TaskId"] != "HEADER"]
        assert len(task_items) == 3
        for task in task_items:
            assert "Status_New" in task


    def test_create_job_with_custom_configuration(self, mock_dynamodb):
        """POST /jobs should accept custom sqsSubmitLimit and maxContainers."""
        table = mock_dynamodb["table"]
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="POST",
            path="/jobs",
            body={
                "jobName": "Custom Config Job",
                "sqsSubmitLimit": 100,
                "maxContainers": 20,
                "tasks": [{"payload": {}}],
            },
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 201
        body = json.loads(response["body"])
        job_id = body["jobId"]

        header = table.get_item(Key={"JobId": job_id, "TaskId": "HEADER"})
        assert header["Item"]["SqsSubmitLimit"] == 100
        assert header["Item"]["MaxContainers"] == 20

    def test_create_job_with_phases(self, mock_dynamodb):
        """POST /jobs should support multi-phase jobs."""
        table = mock_dynamodb["table"]
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="POST",
            path="/jobs",
            body={
                "jobName": "Multi-Phase Job",
                "phases": ["discover", "process", "validate"],
                "tasks": [
                    {"phase": "discover", "payload": {}},
                    {"phase": "process", "payload": {}},
                ],
            },
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 201
        body = json.loads(response["body"])
        job_id = body["jobId"]

        header = table.get_item(Key={"JobId": job_id, "TaskId": "HEADER"})
        assert header["Item"]["Phases"] == ["discover", "process", "validate"]
        assert header["Item"]["CurrentPhase"] == "discover"

    def test_create_job_generates_uuid(self, mock_dynamodb):
        """POST /jobs should generate a UUID for the job."""
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="POST",
            path="/jobs",
            body={
                "jobName": "UUID Test Job",
                "tasks": [{"payload": {}}],
            },
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 201
        body = json.loads(response["body"])

        # Verify jobId is a valid UUID format
        job_id = body["jobId"]
        assert len(job_id) == 36
        assert job_id.count("-") == 4


class TestPostJobsValidatesRequiredFields:
    """Test: POST /jobs validates required fields."""

    def test_missing_job_name_returns_400(self, mock_dynamodb):
        """POST /jobs without jobName should return 400."""
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="POST",
            path="/jobs",
            body={
                "tasks": [{"payload": {}}],
            },
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 400
        body = json.loads(response["body"])
        assert "error" in body
        assert "jobName" in body["error"]

    def test_empty_job_name_returns_400(self, mock_dynamodb):
        """POST /jobs with empty jobName should return 400."""
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="POST",
            path="/jobs",
            body={
                "jobName": "",
                "tasks": [{"payload": {}}],
            },
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 400
        body = json.loads(response["body"])
        assert "error" in body

    def test_missing_tasks_returns_400(self, mock_dynamodb):
        """POST /jobs without tasks should return 400."""
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="POST",
            path="/jobs",
            body={
                "jobName": "Test Job",
            },
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 400
        body = json.loads(response["body"])
        assert "error" in body
        assert "tasks" in body["error"]

    def test_empty_tasks_array_returns_400(self, mock_dynamodb):
        """POST /jobs with empty tasks array should return 400."""
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="POST",
            path="/jobs",
            body={
                "jobName": "Test Job",
                "tasks": [],
            },
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 400
        body = json.loads(response["body"])
        assert "error" in body


    def test_invalid_sqs_submit_limit_returns_400(self, mock_dynamodb):
        """POST /jobs with invalid sqsSubmitLimit should return 400."""
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="POST",
            path="/jobs",
            body={
                "jobName": "Test Job",
                "sqsSubmitLimit": -1,
                "tasks": [{"payload": {}}],
            },
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 400
        body = json.loads(response["body"])
        assert "error" in body

    def test_invalid_max_containers_returns_400(self, mock_dynamodb):
        """POST /jobs with invalid maxContainers should return 400."""
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="POST",
            path="/jobs",
            body={
                "jobName": "Test Job",
                "maxContainers": 0,
                "tasks": [{"payload": {}}],
            },
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 400
        body = json.loads(response["body"])
        assert "error" in body

    def test_invalid_phases_returns_400(self, mock_dynamodb):
        """POST /jobs with invalid phases should return 400."""
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="POST",
            path="/jobs",
            body={
                "jobName": "Test Job",
                "phases": [],
                "tasks": [{"payload": {}}],
            },
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 400
        body = json.loads(response["body"])
        assert "error" in body

    def test_task_phase_not_in_phases_list_returns_400(self, mock_dynamodb):
        """POST /jobs with task phase not in phases list should return 400."""
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="POST",
            path="/jobs",
            body={
                "jobName": "Test Job",
                "phases": ["phase1", "phase2"],
                "tasks": [{"phase": "invalid_phase", "payload": {}}],
            },
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 400
        body = json.loads(response["body"])
        assert "error" in body

    def test_invalid_json_body_returns_400(self, mock_dynamodb):
        """POST /jobs with invalid JSON should return 400."""
        handler_module = setup_handler_module()

        event = {
            "httpMethod": "POST",
            "path": "/jobs",
            "pathParameters": None,
            "body": "not valid json",
            "headers": {"Content-Type": "application/json"},
            "requestContext": {"requestId": "test-request-id"},
        }

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 400
        body = json.loads(response["body"])
        assert "error" in body
        assert "JSON" in body["error"]

    def test_missing_body_returns_400(self, mock_dynamodb):
        """POST /jobs without body should return 400."""
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="POST",
            path="/jobs",
            body=None,
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 400


class TestGetJobReturnsCorrectStatusCounts:
    """Test: GET /jobs/{jobId} returns correct status counts."""

    def test_get_job_returns_job_details(self, mock_dynamodb):
        """GET /jobs/{jobId} should return job details."""
        table = mock_dynamodb["table"]
        handler_module = setup_handler_module()
        job_id = "test-job-001"

        create_job_header(table, job_id, job_name="Status Count Job",
                          phases=["phase1", "phase2"], current_phase="phase1")

        event = create_api_event(
            http_method="GET",
            path=f"/jobs/{job_id}",
            path_params={"jobId": job_id},
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 200
        body = json.loads(response["body"])
        assert body["jobId"] == job_id
        assert body["jobName"] == "Status Count Job"
        assert body["currentPhase"] == "phase1"
        assert body["phases"] == ["phase1", "phase2"]
        assert body["status"] == "ACTIVE"

    def test_get_job_returns_status_counts_from_gsis(self, mock_dynamodb):
        """GET /jobs/{jobId} should return task counts per status using GSIs."""
        table = mock_dynamodb["table"]
        handler_module = setup_handler_module()
        job_id = "test-job-002"

        create_job_header(table, job_id)

        # Create tasks in various statuses
        create_task(table, job_id, "task-new-1", "New")
        create_task(table, job_id, "task-new-2", "New")
        create_task(table, job_id, "task-waiting-1", "Waiting")
        create_task(table, job_id, "task-submitted-1", "Submitted")
        create_task(table, job_id, "task-submitted-2", "Submitted")
        create_task(table, job_id, "task-submitted-3", "Submitted")
        create_task(table, job_id, "task-running-1", "Running")
        create_task(table, job_id, "task-complete-1", "Complete")
        create_task(table, job_id, "task-complete-2", "Complete")

        event = create_api_event(
            http_method="GET",
            path=f"/jobs/{job_id}",
            path_params={"jobId": job_id},
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 200
        body = json.loads(response["body"])
        counts = body["taskCounts"]

        assert counts["new"] == 2
        assert counts["waiting"] == 1
        assert counts["submitted"] == 3
        assert counts["running"] == 1
        assert counts["complete"] == 2

    def test_get_job_returns_zero_counts_for_empty_statuses(self, mock_dynamodb):
        """GET /jobs/{jobId} should return 0 for statuses with no tasks."""
        table = mock_dynamodb["table"]
        handler_module = setup_handler_module()
        job_id = "test-job-003"

        create_job_header(table, job_id)
        # Only create tasks in New status
        create_task(table, job_id, "task-new-1", "New")

        event = create_api_event(
            http_method="GET",
            path=f"/jobs/{job_id}",
            path_params={"jobId": job_id},
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 200
        body = json.loads(response["body"])
        counts = body["taskCounts"]

        assert counts["new"] == 1
        assert counts["waiting"] == 0
        assert counts["submitted"] == 0
        assert counts["running"] == 0
        assert counts["complete"] == 0


class TestGetJobsReturnsAllJobs:
    """Test: GET /jobs returns all jobs."""

    def test_get_jobs_returns_all_jobs(self, mock_dynamodb):
        """GET /jobs should return all jobs."""
        table = mock_dynamodb["table"]
        handler_module = setup_handler_module()

        # Create multiple jobs
        create_job_header(table, "job-001", job_name="Job One")
        create_job_header(table, "job-002", job_name="Job Two")
        create_job_header(table, "job-003", job_name="Job Three")

        event = create_api_event(
            http_method="GET",
            path="/jobs",
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 200
        body = json.loads(response["body"])
        assert "jobs" in body
        assert len(body["jobs"]) == 3

        job_names = [j["jobName"] for j in body["jobs"]]
        assert "Job One" in job_names
        assert "Job Two" in job_names
        assert "Job Three" in job_names

    def test_get_jobs_returns_empty_list_when_no_jobs(self, mock_dynamodb):
        """GET /jobs should return empty list when no jobs exist."""
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="GET",
            path="/jobs",
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 200
        body = json.loads(response["body"])
        assert body["jobs"] == []

    def test_get_jobs_returns_job_summaries(self, mock_dynamodb):
        """GET /jobs should return job summaries with key fields."""
        table = mock_dynamodb["table"]
        handler_module = setup_handler_module()

        create_job_header(table, "job-001", job_name="Summary Test Job",
                          phases=["phase1", "phase2"], current_phase="phase1")

        event = create_api_event(
            http_method="GET",
            path="/jobs",
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 200
        body = json.loads(response["body"])
        job = body["jobs"][0]

        assert job["jobId"] == "job-001"
        assert job["jobName"] == "Summary Test Job"
        assert job["currentPhase"] == "phase1"
        assert job["phases"] == ["phase1", "phase2"]
        assert job["status"] == "ACTIVE"
        assert "createdAt" in job

    def test_get_jobs_excludes_task_rows(self, mock_dynamodb):
        """GET /jobs should only return HEADER rows, not task rows."""
        table = mock_dynamodb["table"]
        handler_module = setup_handler_module()

        create_job_header(table, "job-001", job_name="Job With Tasks")
        create_task(table, "job-001", "task-001", "New")
        create_task(table, "job-001", "task-002", "New")

        event = create_api_event(
            http_method="GET",
            path="/jobs",
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 200
        body = json.loads(response["body"])
        # Should only return 1 job, not the task rows
        assert len(body["jobs"]) == 1
        assert body["jobs"][0]["jobId"] == "job-001"


class TestNotFoundForNonExistentJob:
    """Test: 404 returned for non-existent job."""

    def test_get_nonexistent_job_returns_404(self, mock_dynamodb):
        """GET /jobs/{jobId} for non-existent job should return 404."""
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="GET",
            path="/jobs/nonexistent-job-id",
            path_params={"jobId": "nonexistent-job-id"},
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 404
        body = json.loads(response["body"])
        assert "error" in body
        assert "not found" in body["error"].lower()

    def test_get_job_with_only_tasks_returns_404(self, mock_dynamodb):
        """GET /jobs/{jobId} should return 404 if only task rows exist (no header)."""
        table = mock_dynamodb["table"]
        handler_module = setup_handler_module()
        job_id = "orphan-tasks-job"

        # Create task rows without a header
        create_task(table, job_id, "task-001", "New")
        create_task(table, job_id, "task-002", "New")

        event = create_api_event(
            http_method="GET",
            path=f"/jobs/{job_id}",
            path_params={"jobId": job_id},
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 404


class TestCorsAndOptions:
    """Test CORS headers and OPTIONS handling."""

    def test_response_includes_cors_headers(self, mock_dynamodb):
        """All responses should include CORS headers."""
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="GET",
            path="/jobs",
        )

        response = handler_module.handler(event, create_mock_context())

        assert "Access-Control-Allow-Origin" in response["headers"]
        assert response["headers"]["Access-Control-Allow-Origin"] == "*"

    def test_options_request_returns_200(self, mock_dynamodb):
        """OPTIONS request should return 200 for CORS preflight."""
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="OPTIONS",
            path="/jobs",
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 200


class TestMethodNotAllowed:
    """Test method not allowed responses."""

    def test_delete_jobs_returns_405(self, mock_dynamodb):
        """DELETE /jobs should return 405 Method Not Allowed."""
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="DELETE",
            path="/jobs",
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 405
        body = json.loads(response["body"])
        assert "error" in body

    def test_put_jobs_returns_405(self, mock_dynamodb):
        """PUT /jobs should return 405 Method Not Allowed."""
        handler_module = setup_handler_module()

        event = create_api_event(
            http_method="PUT",
            path="/jobs",
            body={"jobName": "Test"},
        )

        response = handler_module.handler(event, create_mock_context())

        assert response["statusCode"] == 405
