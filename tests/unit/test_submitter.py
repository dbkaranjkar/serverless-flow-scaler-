"""
Unit tests for Submitter Lambda Handler.

Tests cover:
- Task submission when under limit
- Task set to waiting when at limit
- Waiting task promotion when running task frees a slot
- Phase advancement when all tasks complete
- Garbage collection removes sparse status attributes
- Conditional update failures handled correctly
"""

import json
import os
from datetime import datetime, timezone
from unittest.mock import patch, MagicMock

import boto3
import pytest
from moto import mock_aws


# Set environment variables before importing handler
os.environ["TABLE_NAME"] = "test-jobs-table"
os.environ["QUEUE_URL"] = "https://sqs.us-east-1.amazonaws.com/123456789012/test-queue"
os.environ["POWERTOOLS_SERVICE_NAME"] = "test-submitter"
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
def mock_aws_services(aws_credentials):
    """Create mock DynamoDB table and SQS queue together."""
    with mock_aws():
        dynamodb = boto3.resource("dynamodb", region_name="us-east-1")
        table = create_dynamodb_table(dynamodb)
        sqs = boto3.client("sqs", region_name="us-east-1")
        queue_url = sqs.create_queue(QueueName="test-queue")["QueueUrl"]
        yield {"table": table, "sqs": sqs, "queue_url": queue_url, "dynamodb": dynamodb}


def create_job_header(table, job_id: str, sqs_submit_limit: int = 50, 
                      phases: list = None, current_phase: str = "default"):
    """Helper to create a job header row."""
    if phases is None:
        phases = ["default"]
    table.put_item(
        Item={
            "JobId": job_id,
            "TaskId": "HEADER",
            "JobName": "Test Job",
            "SqsSubmitLimit": sqs_submit_limit,
            "MaxContainers": 10,
            "Phases": phases,
            "CurrentPhase": current_phase,
            "Status": "ACTIVE",
            "CreatedAt": datetime.now(timezone.utc).isoformat(),
        }
    )


def create_task(table, job_id: str, task_id: str, status: str, 
                phase: str = "default", timestamp: str = None):
    """Helper to create a task row with a specific status."""
    if timestamp is None:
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


def create_stream_record(job_id: str, task_id: str, new_status: str = None, 
                         old_status: str = None, phase: str = "default"):
    """Helper to create a DynamoDB stream record."""
    timestamp = datetime.now(timezone.utc).isoformat()
    new_image = {
        "JobId": {"S": job_id},
        "TaskId": {"S": task_id},
        "Phase": {"S": phase},
        "TaskPayload": {"M": {"data": {"S": "test"}}},
        "CreatedAt": {"S": timestamp},
    }
    old_image = {
        "JobId": {"S": job_id},
        "TaskId": {"S": task_id},
        "Phase": {"S": phase},
        "CreatedAt": {"S": timestamp},
    }
    if new_status:
        new_image[f"Status_{new_status}"] = {"S": timestamp}
    if old_status:
        old_image[f"Status_{old_status}"] = {"S": timestamp}
    return {
        "eventName": "MODIFY" if old_status else "INSERT",
        "dynamodb": {
            "NewImage": new_image,
            "OldImage": old_image if old_status else {},
        },
    }


def setup_handler_module():
    """Import and reinitialize handler module with mock AWS clients."""
    import src.lambdas.submitter.handler as handler_module
    handler_module.dynamodb = boto3.resource("dynamodb", region_name="us-east-1")
    handler_module.sqs = boto3.client("sqs", region_name="us-east-1")
    handler_module.table = handler_module.dynamodb.Table("test-jobs-table")
    return handler_module


class TestTaskSubmittedUnderLimit:
    """Test: task submitted when under limit."""

    def test_new_task_submitted_when_under_limit(self, mock_aws_services):
        """When submitted count < limit, task should be sent to SQS and status updated."""
        table = mock_aws_services["table"]
        sqs = mock_aws_services["sqs"]
        queue_url = mock_aws_services["queue_url"]
        job_id = "job-001"
        task_id = "task-001"
        
        create_job_header(table, job_id, sqs_submit_limit=50)
        create_task(table, job_id, task_id, "New")
        
        handler_module = setup_handler_module()
        record = create_stream_record(job_id, task_id, new_status="New")
        handler_module.process_record(record)
        
        # Verify task status updated to Submitted
        response = table.get_item(Key={"JobId": job_id, "TaskId": task_id})
        item = response["Item"]
        assert "Status_Submitted" in item
        assert "Status_New" not in item
        
        # Verify message sent to SQS
        messages = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10)
        assert "Messages" in messages
        assert len(messages["Messages"]) == 1
        body = json.loads(messages["Messages"][0]["Body"])
        assert body["jobId"] == job_id
        assert body["taskId"] == task_id

    def test_multiple_tasks_submitted_under_limit(self, mock_aws_services):
        """Multiple tasks should be submitted when all are under the limit."""
        table = mock_aws_services["table"]
        sqs = mock_aws_services["sqs"]
        queue_url = mock_aws_services["queue_url"]
        job_id = "job-002"
        
        create_job_header(table, job_id, sqs_submit_limit=5)
        handler_module = setup_handler_module()
        
        # Create and process 3 tasks (under limit of 5)
        for i in range(3):
            task_id = f"task-{i:03d}"
            create_task(table, job_id, task_id, "New")
            record = create_stream_record(job_id, task_id, new_status="New")
            handler_module.process_record(record)
        
        # Verify all 3 tasks are Submitted
        for i in range(3):
            task_id = f"task-{i:03d}"
            response = table.get_item(Key={"JobId": job_id, "TaskId": task_id})
            assert "Status_Submitted" in response["Item"]
        
        # Verify 3 messages in SQS
        messages = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10)
        assert len(messages["Messages"]) == 3



class TestTaskWaitingAtLimit:
    """Test: task set to waiting when at limit."""

    def test_task_set_to_waiting_when_at_limit(self, mock_aws_services):
        """When submitted count >= limit, task should be set to Waiting."""
        table = mock_aws_services["table"]
        sqs = mock_aws_services["sqs"]
        queue_url = mock_aws_services["queue_url"]
        job_id = "job-003"
        
        create_job_header(table, job_id, sqs_submit_limit=2)
        handler_module = setup_handler_module()
        
        # Create 2 tasks already in Submitted status (at limit)
        create_task(table, job_id, "task-001", "Submitted")
        create_task(table, job_id, "task-002", "Submitted")
        
        # Create a new task
        create_task(table, job_id, "task-003", "New")
        record = create_stream_record(job_id, "task-003", new_status="New")
        handler_module.process_record(record)
        
        # Verify task is set to Waiting (not Submitted)
        response = table.get_item(Key={"JobId": job_id, "TaskId": "task-003"})
        item = response["Item"]
        assert "Status_Waiting" in item
        assert "Status_Submitted" not in item
        assert "Status_New" not in item
        
        # Verify no new message sent to SQS
        messages = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10)
        assert "Messages" not in messages or len(messages.get("Messages", [])) == 0

    def test_task_waiting_when_over_limit(self, mock_aws_services):
        """When submitted count > limit, task should be set to Waiting."""
        table = mock_aws_services["table"]
        job_id = "job-004"
        
        create_job_header(table, job_id, sqs_submit_limit=1)
        handler_module = setup_handler_module()
        
        # Create 3 tasks already in Submitted status (over limit)
        for i in range(3):
            create_task(table, job_id, f"task-{i:03d}", "Submitted")
        
        # Create a new task
        create_task(table, job_id, "task-new", "New")
        record = create_stream_record(job_id, "task-new", new_status="New")
        handler_module.process_record(record)
        
        # Verify task is set to Waiting
        response = table.get_item(Key={"JobId": job_id, "TaskId": "task-new"})
        assert "Status_Waiting" in response["Item"]



class TestWaitingTaskPromotion:
    """Test: waiting task promoted when running task frees a slot."""

    def test_waiting_task_promoted_on_running_transition(self, mock_aws_services):
        """When a task transitions to Running, oldest waiting task should be promoted."""
        table = mock_aws_services["table"]
        sqs = mock_aws_services["sqs"]
        queue_url = mock_aws_services["queue_url"]
        job_id = "job-005"
        
        create_job_header(table, job_id, sqs_submit_limit=2)
        handler_module = setup_handler_module()
        
        # Create 1 task in Submitted status
        create_task(table, job_id, "task-001", "Submitted")
        
        # Create 1 task in Waiting status (oldest)
        create_task(table, job_id, "task-waiting", "Waiting", timestamp="2024-01-01T00:00:00Z")
        
        # Create a task transitioning to Running (this frees a slot)
        create_task(table, job_id, "task-running", "Running")
        record = create_stream_record(job_id, "task-running", new_status="Running", old_status="Submitted")
        handler_module.process_record(record)
        
        # Verify waiting task was promoted to Submitted
        response = table.get_item(Key={"JobId": job_id, "TaskId": "task-waiting"})
        item = response["Item"]
        assert "Status_Submitted" in item
        assert "Status_Waiting" not in item
        
        # Verify message sent to SQS for promoted task
        messages = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10)
        assert "Messages" in messages
        body = json.loads(messages["Messages"][0]["Body"])
        assert body["taskId"] == "task-waiting"

    def test_oldest_waiting_task_promoted_first(self, mock_aws_services):
        """The oldest waiting task (by timestamp) should be promoted first."""
        table = mock_aws_services["table"]
        job_id = "job-006"
        
        create_job_header(table, job_id, sqs_submit_limit=2)
        handler_module = setup_handler_module()
        
        # Create 1 task in Submitted status
        create_task(table, job_id, "task-001", "Submitted")
        
        # Create multiple waiting tasks with different timestamps
        create_task(table, job_id, "task-waiting-new", "Waiting", timestamp="2024-01-03T00:00:00Z")
        create_task(table, job_id, "task-waiting-old", "Waiting", timestamp="2024-01-01T00:00:00Z")
        create_task(table, job_id, "task-waiting-mid", "Waiting", timestamp="2024-01-02T00:00:00Z")
        
        # Create a task transitioning to Running
        create_task(table, job_id, "task-running", "Running")
        record = create_stream_record(job_id, "task-running", new_status="Running", old_status="Submitted")
        handler_module.process_record(record)
        
        # Verify the oldest waiting task was promoted
        response = table.get_item(Key={"JobId": job_id, "TaskId": "task-waiting-old"})
        assert "Status_Submitted" in response["Item"]
        
        # Verify newer waiting tasks are still waiting
        response = table.get_item(Key={"JobId": job_id, "TaskId": "task-waiting-new"})
        assert "Status_Waiting" in response["Item"]
        response = table.get_item(Key={"JobId": job_id, "TaskId": "task-waiting-mid"})
        assert "Status_Waiting" in response["Item"]


    def test_no_promotion_when_still_at_limit(self, mock_aws_services):
        """No promotion should occur if still at the submission limit."""
        table = mock_aws_services["table"]
        job_id = "job-007"
        
        create_job_header(table, job_id, sqs_submit_limit=2)
        handler_module = setup_handler_module()
        
        # Create 2 tasks in Submitted status (at limit)
        create_task(table, job_id, "task-001", "Submitted")
        create_task(table, job_id, "task-002", "Submitted")
        
        # Create a waiting task
        create_task(table, job_id, "task-waiting", "Waiting")
        
        # Create a task transitioning to Running (but we're still at limit)
        create_task(table, job_id, "task-running", "Running")
        record = create_stream_record(job_id, "task-running", new_status="Running", old_status="Submitted")
        handler_module.process_record(record)
        
        # Verify waiting task is still waiting (since we're at limit)
        response = table.get_item(Key={"JobId": job_id, "TaskId": "task-waiting"})
        assert "Status_Waiting" in response["Item"]


class TestPhaseAdvancement:
    """Test: phase advancement when all tasks complete."""

    def test_phase_advances_when_all_tasks_complete(self, mock_aws_services):
        """When all tasks in current phase complete, job should advance to next phase."""
        table = mock_aws_services["table"]
        job_id = "job-008"
        
        create_job_header(table, job_id, phases=["phase1", "phase2", "phase3"], current_phase="phase1")
        handler_module = setup_handler_module()
        
        # Create a task in phase1 that's completing
        create_task(table, job_id, "task-001", "Complete", phase="phase1")
        record = create_stream_record(job_id, "task-001", new_status="Complete", old_status="Running", phase="phase1")
        handler_module.process_record(record)
        
        # Verify job advanced to phase2
        response = table.get_item(Key={"JobId": job_id, "TaskId": "HEADER"})
        assert response["Item"]["CurrentPhase"] == "phase2"

    def test_job_marked_complete_on_final_phase(self, mock_aws_services):
        """When all tasks in final phase complete, job should be marked complete."""
        table = mock_aws_services["table"]
        job_id = "job-009"
        
        create_job_header(table, job_id, phases=["phase1", "phase2"], current_phase="phase2")
        handler_module = setup_handler_module()
        
        # Create a task in phase2 that's completing
        create_task(table, job_id, "task-001", "Complete", phase="phase2")
        record = create_stream_record(job_id, "task-001", new_status="Complete", old_status="Running", phase="phase2")
        handler_module.process_record(record)
        
        # Verify job is marked complete
        response = table.get_item(Key={"JobId": job_id, "TaskId": "HEADER"})
        assert response["Item"]["Status"] == "COMPLETE"


    def test_phase_not_advanced_with_incomplete_tasks(self, mock_aws_services):
        """Phase should not advance if there are still incomplete tasks."""
        table = mock_aws_services["table"]
        job_id = "job-010"
        
        create_job_header(table, job_id, phases=["phase1", "phase2"], current_phase="phase1")
        handler_module = setup_handler_module()
        
        # Create one task completing and one still running in phase1
        create_task(table, job_id, "task-001", "Complete", phase="phase1")
        create_task(table, job_id, "task-002", "Running", phase="phase1")
        
        record = create_stream_record(job_id, "task-001", new_status="Complete", old_status="Running", phase="phase1")
        handler_module.process_record(record)
        
        # Verify job is still on phase1
        response = table.get_item(Key={"JobId": job_id, "TaskId": "HEADER"})
        assert response["Item"]["CurrentPhase"] == "phase1"


class TestGarbageCollection:
    """Test: garbage collection removes sparse status attributes."""

    def test_garbage_collection_removes_old_status_attributes(self, mock_aws_services):
        """Completed tasks should have old status attributes removed."""
        table = mock_aws_services["table"]
        job_id = "job-011"
        task_id = "task-001"
        
        create_job_header(table, job_id)
        handler_module = setup_handler_module()
        
        # Create a task with multiple status attributes (simulating history)
        timestamp = datetime.now(timezone.utc).isoformat()
        table.put_item(
            Item={
                "JobId": job_id,
                "TaskId": task_id,
                "Phase": "default",
                "TaskPayload": {"data": "test"},
                "Status_New": "2024-01-01T00:00:00Z",
                "Status_Waiting": "2024-01-01T00:01:00Z",
                "Status_Submitted": "2024-01-01T00:02:00Z",
                "Status_Running": "2024-01-01T00:03:00Z",
                "Status_Complete": timestamp,
                "CreatedAt": timestamp,
            }
        )
        
        record = create_stream_record(job_id, task_id, new_status="Complete", old_status="Running")
        handler_module.process_record(record)
        
        # Verify old status attributes are removed
        response = table.get_item(Key={"JobId": job_id, "TaskId": task_id})
        item = response["Item"]
        assert "Status_Complete" in item
        assert "Status_New" not in item
        assert "Status_Waiting" not in item
        assert "Status_Submitted" not in item
        assert "Status_Running" not in item


    def test_garbage_collection_preserves_other_attributes(self, mock_aws_services):
        """Garbage collection should preserve non-status attributes."""
        table = mock_aws_services["table"]
        job_id = "job-012"
        task_id = "task-001"
        
        create_job_header(table, job_id)
        handler_module = setup_handler_module()
        
        # Create a task with extra attributes
        timestamp = datetime.now(timezone.utc).isoformat()
        table.put_item(
            Item={
                "JobId": job_id,
                "TaskId": task_id,
                "Phase": "default",
                "TaskPayload": {"data": "important"},
                "CustomField": "preserve-me",
                "Status_Running": "2024-01-01T00:03:00Z",
                "Status_Complete": timestamp,
                "CreatedAt": timestamp,
            }
        )
        
        record = create_stream_record(job_id, task_id, new_status="Complete", old_status="Running")
        handler_module.process_record(record)
        
        # Verify non-status attributes are preserved
        response = table.get_item(Key={"JobId": job_id, "TaskId": task_id})
        item = response["Item"]
        assert item["CustomField"] == "preserve-me"
        assert item["TaskPayload"]["data"] == "important"
        assert item["Phase"] == "default"


class TestConditionalUpdateFailures:
    """Test: conditional update failures handled correctly."""

    def test_conditional_update_failure_returns_false(self, mock_aws_services):
        """update_task_status should return False when condition fails."""
        table = mock_aws_services["table"]
        job_id = "job-013"
        task_id = "task-001"
        
        create_job_header(table, job_id)
        handler_module = setup_handler_module()
        
        # Create a task in Submitted status (not New)
        create_task(table, job_id, task_id, "Submitted")
        
        # Try to update from New to Submitted (should fail - task is not in New status)
        result = handler_module.update_task_status(job_id, task_id, "New", "Submitted")
        assert result is False
        
        # Verify task status unchanged
        response = table.get_item(Key={"JobId": job_id, "TaskId": task_id})
        assert "Status_Submitted" in response["Item"]


    def test_concurrent_status_change_handled_gracefully(self, mock_aws_services):
        """When task status changes concurrently, handler should handle gracefully."""
        table = mock_aws_services["table"]
        job_id = "job-014"
        task_id = "task-001"
        
        create_job_header(table, job_id)
        handler_module = setup_handler_module()
        
        # Create a task that appears to be New in the stream record
        # but has already been updated to Submitted in the table
        create_task(table, job_id, task_id, "Submitted")
        
        # Process a stream record that shows the task as New
        record = create_stream_record(job_id, task_id, new_status="New")
        
        # This should not raise an exception
        handler_module.process_record(record)
        
        # Task should still be in Submitted status (unchanged)
        response = table.get_item(Key={"JobId": job_id, "TaskId": task_id})
        assert "Status_Submitted" in response["Item"]

    def test_missing_job_header_handled(self, mock_aws_services):
        """When job header is missing, handler should handle gracefully."""
        table = mock_aws_services["table"]
        job_id = "job-015"
        task_id = "task-001"
        
        handler_module = setup_handler_module()
        
        # Create a task without a job header
        create_task(table, job_id, task_id, "New")
        
        # Process the record - should not raise exception
        record = create_stream_record(job_id, task_id, new_status="New")
        handler_module.process_record(record)
        
        # Task should remain in New status (no update possible without header)
        response = table.get_item(Key={"JobId": job_id, "TaskId": task_id})
        assert "Status_New" in response["Item"]


class TestLambdaHandler:
    """Test the main Lambda handler function."""

    def test_handler_processes_multiple_records(self, mock_aws_services):
        """Handler should process multiple records in a batch."""
        table = mock_aws_services["table"]
        job_id = "job-016"
        
        create_job_header(table, job_id, sqs_submit_limit=10)
        handler_module = setup_handler_module()
        
        # Create multiple tasks
        for i in range(3):
            create_task(table, job_id, f"task-{i:03d}", "New")
        
        # Create event with multiple records
        event = {
            "Records": [
                create_stream_record(job_id, f"task-{i:03d}", new_status="New")
                for i in range(3)
            ]
        }
        
        # Create mock Lambda context
        mock_context = MagicMock()
        mock_context.function_name = "test-submitter"
        mock_context.memory_limit_in_mb = 256
        mock_context.invoked_function_arn = "arn:aws:lambda:us-east-1:123456789012:function:test"
        mock_context.aws_request_id = "test-request-id"
        
        # Process the event
        response = handler_module.handler(event, mock_context)
        
        assert response["statusCode"] == 200
        body = json.loads(response["body"])
        assert body["processed"] == 3
        assert body["errors"] == 0


    def test_handler_skips_header_rows(self, mock_aws_services):
        """Handler should skip HEADER rows."""
        table = mock_aws_services["table"]
        job_id = "job-017"
        
        create_job_header(table, job_id)
        handler_module = setup_handler_module()
        
        # Create a stream record for HEADER row
        record = create_stream_record(job_id, "HEADER", new_status="New")
        
        # Process should not raise and should skip the record
        handler_module.process_record(record)
        
        # Header should be unchanged
        response = table.get_item(Key={"JobId": job_id, "TaskId": "HEADER"})
        assert response["Item"]["Status"] == "ACTIVE"

    def test_handler_returns_error_count(self, mock_aws_services):
        """Handler should count and return errors."""
        handler_module = setup_handler_module()
        
        # Create event with invalid record (missing required fields)
        event = {
            "Records": [
                {"eventName": "INSERT", "dynamodb": {"NewImage": {}}}
            ]
        }
        
        # Create mock Lambda context
        mock_context = MagicMock()
        mock_context.function_name = "test-submitter"
        mock_context.memory_limit_in_mb = 256
        mock_context.invoked_function_arn = "arn:aws:lambda:us-east-1:123456789012:function:test"
        mock_context.aws_request_id = "test-request-id"
        
        response = handler_module.handler(event, mock_context)
        
        assert response["statusCode"] == 200
        body = json.loads(response["body"])
        # Record should be processed but logged as warning (missing JobId/TaskId)
        assert body["processed"] == 1


class TestHelperFunctions:
    """Test helper functions."""

    def test_deserialize_dynamodb_map(self, mock_aws_services):
        """Test DynamoDB map deserialization."""
        handler_module = setup_handler_module()
        
        ddb_map = {
            "string_field": {"S": "value"},
            "number_field": {"N": "42"},
            "float_field": {"N": "3.14"},
            "bool_field": {"BOOL": True},
            "null_field": {"NULL": True},
            "nested": {"M": {"inner": {"S": "nested_value"}}},
        }
        
        result = handler_module._deserialize_dynamodb_map(ddb_map)
        
        assert result["string_field"] == "value"
        assert result["number_field"] == 42
        assert result["float_field"] == 3.14
        assert result["bool_field"] is True
        assert result["null_field"] is None
        assert result["nested"]["inner"] == "nested_value"

    def test_convert_to_stream_format(self, mock_aws_services):
        """Test conversion to DynamoDB stream format."""
        handler_module = setup_handler_module()
        
        item = {
            "string_field": "value",
            "number_field": 42,
            "bool_field": True,
            "null_field": None,
            "nested": {"inner": "nested_value"},
        }
        
        result = handler_module._convert_to_stream_format(item)
        
        assert result["string_field"] == {"S": "value"}
        assert result["number_field"] == {"N": "42"}
        assert result["bool_field"] == {"BOOL": True}
        assert result["null_field"] == {"NULL": True}
        assert result["nested"]["M"]["inner"] == {"S": "nested_value"}