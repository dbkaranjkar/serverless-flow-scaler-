"""
Sample Worker for Scaler Framework

This worker polls SQS for tasks, processes them, and updates DynamoDB status.
It supports:
- SIGTERM signal handling for graceful shutdown
- 5-minute idle timeout for self-termination
- Configurable work duration via WORK_DURATION env var
- Dynamic fan-out via FAN_OUT_COUNT env var

Environment Variables:
- TABLE_NAME: DynamoDB table name (required)
- QUEUE_URL: SQS queue URL (required)
- WORK_DURATION: Simulated work duration in seconds (default: 5)
- FAN_OUT_COUNT: Number of child tasks to create (default: 0)
"""

import json
import logging
import os
import signal
import sys
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import boto3
from botocore.exceptions import ClientError

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger(__name__)

# Environment variables
TABLE_NAME = os.environ.get("TABLE_NAME", "")
QUEUE_URL = os.environ.get("QUEUE_URL", "")
WORK_DURATION = int(os.environ.get("WORK_DURATION", "5"))
FAN_OUT_COUNT = int(os.environ.get("FAN_OUT_COUNT", "0"))

# Constants
IDLE_TIMEOUT_SECONDS = 300  # 5 minutes
SQS_WAIT_TIME_SECONDS = 20  # Long polling

# AWS clients
sqs = boto3.client("sqs")
dynamodb = boto3.resource("dynamodb")
table = None

# Global shutdown flag
shutdown_requested = False


def signal_handler(signum: int, frame: Any) -> None:
    """Handle SIGTERM signal for graceful shutdown."""
    global shutdown_requested
    logger.info(f"Received signal {signum}, initiating graceful shutdown...")
    shutdown_requested = True


def get_current_timestamp() -> str:
    """Return current UTC timestamp in ISO format."""
    return datetime.now(timezone.utc).isoformat()


def update_task_status(
    job_id: str, task_id: str, from_status: str, to_status: str
) -> bool:
    """
    Update task status in DynamoDB with conditional expression.

    Args:
        job_id: The job identifier
        task_id: The task identifier
        from_status: Current status attribute name (e.g., 'Status_Submitted')
        to_status: Target status attribute name (e.g., 'Status_Running')

    Returns:
        True if update succeeded, False otherwise
    """
    timestamp = get_current_timestamp()

    try:
        table.update_item(
            Key={"JobId": job_id, "TaskId": task_id},
            UpdateExpression=f"SET {to_status} = :ts, UpdatedAt = :ts REMOVE {from_status}",
            ConditionExpression=f"attribute_exists({from_status})",
            ExpressionAttributeValues={":ts": timestamp},
        )
        logger.info(f"Updated task {task_id}: {from_status} -> {to_status}")
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            logger.warning(
                f"Conditional check failed for task {task_id}: "
                f"expected {from_status} to exist"
            )
            return False
        logger.error(f"Error updating task status: {e}")
        raise


def get_job_header(job_id: str) -> dict[str, Any] | None:
    """Fetch the job header row from DynamoDB."""
    try:
        response = table.get_item(Key={"JobId": job_id, "TaskId": "HEADER"})
        return response.get("Item")
    except ClientError as e:
        logger.error(f"Error fetching job header: {e}")
        return None


def create_child_tasks(job_id: str, parent_task_id: str, count: int) -> None:
    """
    Create child task rows in DynamoDB with Status_New.

    Child tasks inherit the parent job's configuration and flow through
    the same EventBridge Pipes -> Submitter -> SQS pipeline.

    Args:
        job_id: The parent job identifier
        parent_task_id: The parent task identifier
        count: Number of child tasks to create
    """
    if count <= 0:
        return

    # Get job header to inherit phase information
    header = get_job_header(job_id)
    if not header:
        logger.error(f"Cannot create child tasks: job header not found for {job_id}")
        return

    current_phase = header.get("CurrentPhase", "default")
    timestamp = get_current_timestamp()

    logger.info(f"Creating {count} child tasks for parent task {parent_task_id}")

    # Batch write child tasks
    with table.batch_writer() as batch:
        for i in range(count):
            child_task_id = str(uuid.uuid4())
            child_item = {
                "JobId": job_id,
                "TaskId": child_task_id,
                "Phase": current_phase,
                "ParentTaskId": parent_task_id,
                "TaskPayload": {"childIndex": i, "parentTaskId": parent_task_id},
                "Status_New": timestamp,
                "CreatedAt": timestamp,
            }
            batch.put_item(Item=child_item)
            logger.debug(f"Created child task {child_task_id}")

    logger.info(f"Successfully created {count} child tasks")


def process_task(message: dict[str, Any]) -> None:
    """
    Process a single task from SQS.

    1. Parse message body
    2. Update status to Running
    3. Simulate work (configurable duration)
    4. Create child tasks if fan-out enabled
    5. Update status to Complete

    Args:
        message: SQS message containing task data
    """
    body = json.loads(message["Body"])
    job_id = body["jobId"]
    task_id = body["taskId"]
    phase = body.get("phase", "unknown")

    logger.info(f"Processing task {task_id} (job: {job_id}, phase: {phase})")

    # Update status: Submitted -> Running
    if not update_task_status(job_id, task_id, "Status_Submitted", "Status_Running"):
        logger.warning(f"Failed to update task {task_id} to Running, skipping")
        return

    # Simulate work
    logger.info(f"Simulating work for {WORK_DURATION} seconds...")
    time.sleep(WORK_DURATION)

    # Dynamic fan-out: create child tasks if configured
    if FAN_OUT_COUNT > 0:
        create_child_tasks(job_id, task_id, FAN_OUT_COUNT)

    # Update status: Running -> Complete
    if not update_task_status(job_id, task_id, "Status_Running", "Status_Complete"):
        logger.error(f"Failed to update task {task_id} to Complete")
        return

    logger.info(f"Task {task_id} completed successfully")


def delete_message(receipt_handle: str) -> None:
    """Delete a message from SQS after successful processing."""
    try:
        sqs.delete_message(QueueUrl=QUEUE_URL, ReceiptHandle=receipt_handle)
        logger.debug("Message deleted from SQS")
    except ClientError as e:
        logger.error(f"Error deleting message from SQS: {e}")


def poll_and_process() -> bool:
    """
    Poll SQS for messages and process them.

    Returns:
        True if a message was processed, False if no messages available
    """
    try:
        response = sqs.receive_message(
            QueueUrl=QUEUE_URL,
            MaxNumberOfMessages=1,
            WaitTimeSeconds=SQS_WAIT_TIME_SECONDS,
            AttributeNames=["All"],
            MessageAttributeNames=["All"],
        )
    except ClientError as e:
        logger.error(f"Error receiving messages from SQS: {e}")
        return False

    messages = response.get("Messages", [])

    if not messages:
        return False

    for message in messages:
        try:
            process_task(message)
            delete_message(message["ReceiptHandle"])
        except Exception as e:
            logger.error(f"Error processing task: {e}", exc_info=True)
            # Don't delete message on error - let it return to queue after visibility timeout

    return True


def main() -> None:
    """Main worker loop with idle timeout and graceful shutdown."""
    global table

    # Validate environment variables
    if not TABLE_NAME:
        logger.error("TABLE_NAME environment variable is required")
        sys.exit(1)
    if not QUEUE_URL:
        logger.error("QUEUE_URL environment variable is required")
        sys.exit(1)

    # Initialize DynamoDB table reference
    table = dynamodb.Table(TABLE_NAME)

    # Register signal handlers
    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    logger.info("Worker started")
    logger.info(f"TABLE_NAME: {TABLE_NAME}")
    logger.info(f"QUEUE_URL: {QUEUE_URL}")
    logger.info(f"WORK_DURATION: {WORK_DURATION} seconds")
    logger.info(f"FAN_OUT_COUNT: {FAN_OUT_COUNT}")
    logger.info(f"IDLE_TIMEOUT: {IDLE_TIMEOUT_SECONDS} seconds")

    idle_start: float | None = None

    while not shutdown_requested:
        message_processed = poll_and_process()

        if message_processed:
            # Reset idle timer when work is done
            idle_start = None
        else:
            # Start or check idle timer
            if idle_start is None:
                idle_start = time.time()
                logger.debug("No messages, starting idle timer")
            else:
                idle_duration = time.time() - idle_start
                if idle_duration >= IDLE_TIMEOUT_SECONDS:
                    logger.info(
                        f"Idle timeout reached ({IDLE_TIMEOUT_SECONDS}s), "
                        "self-terminating"
                    )
                    break

    logger.info("Worker shutting down")


if __name__ == "__main__":
    main()
