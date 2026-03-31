"""
Submitter Lambda Handler

Processes DynamoDB Stream events via EventBridge Pipes to manage task flow control.
Handles status transitions: New → Waiting/Submitted, Running → promote waiting,
Complete → garbage collect, promote waiting, check phase completion.
"""

import json
import os
from datetime import datetime, timezone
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
sqs = boto3.client("sqs")

# Environment variables
TABLE_NAME = os.environ.get("TABLE_NAME", "")
QUEUE_URL = os.environ.get("QUEUE_URL", "")

# Get table reference
table = dynamodb.Table(TABLE_NAME) if TABLE_NAME else None


def get_current_timestamp() -> str:
    """Return current UTC timestamp in ISO format."""
    return datetime.now(timezone.utc).isoformat()


@tracer.capture_method
def get_job_header(job_id: str) -> dict[str, Any]:
    """
    Fetch the job header row to get job configuration.

    Args:
        job_id: The job identifier

    Returns:
        Job header item with configuration
    """
    response = table.get_item(
        Key={"JobId": job_id, "TaskId": "HEADER"},
        ProjectionExpression="JobId, SqsSubmitLimit, MaxContainers, Phases, CurrentPhase, #s",
        ExpressionAttributeNames={"#s": "Status"},
    )
    return response.get("Item", {})


@tracer.capture_method
def count_submitted_tasks(job_id: str) -> int:
    """
    Count tasks currently in Submitted status using GSI-Submitted.

    Args:
        job_id: The job identifier

    Returns:
        Count of submitted tasks
    """
    response = table.query(
        IndexName="GSI-Submitted",
        KeyConditionExpression="JobId = :job_id",
        ExpressionAttributeValues={":job_id": job_id},
        Select="COUNT",
    )
    return response.get("Count", 0)


@tracer.capture_method
def send_to_sqs(job_id: str, task_id: str, task_data: dict[str, Any]) -> None:
    """
    Send task to SQS queue for processing.

    Args:
        job_id: The job identifier
        task_id: The task identifier
        task_data: Task data from DynamoDB
    """
    # Extract payload from DynamoDB format
    payload = {}
    if "TaskPayload" in task_data:
        payload_attr = task_data["TaskPayload"]
        if "M" in payload_attr:
            payload = _deserialize_dynamodb_map(payload_attr["M"])

    phase = task_data.get("Phase", {}).get("S", "default")

    message = {
        "jobId": job_id,
        "taskId": task_id,
        "phase": phase,
        "payload": payload,
        "submittedAt": get_current_timestamp(),
    }

    sqs.send_message(QueueUrl=QUEUE_URL, MessageBody=json.dumps(message))
    logger.info("Task sent to SQS", job_id=job_id, task_id=task_id)


def _deserialize_dynamodb_map(ddb_map: dict) -> dict:
    """Deserialize a DynamoDB map to a Python dict."""
    result = {}
    for key, value in ddb_map.items():
        if "S" in value:
            result[key] = value["S"]
        elif "N" in value:
            result[key] = float(value["N"]) if "." in value["N"] else int(value["N"])
        elif "BOOL" in value:
            result[key] = value["BOOL"]
        elif "M" in value:
            result[key] = _deserialize_dynamodb_map(value["M"])
        elif "L" in value:
            result[key] = [_deserialize_dynamodb_item(item) for item in value["L"]]
        elif "NULL" in value:
            result[key] = None
    return result


def _deserialize_dynamodb_item(item: dict) -> Any:
    """Deserialize a single DynamoDB attribute value."""
    if "S" in item:
        return item["S"]
    elif "N" in item:
        return float(item["N"]) if "." in item["N"] else int(item["N"])
    elif "BOOL" in item:
        return item["BOOL"]
    elif "M" in item:
        return _deserialize_dynamodb_map(item["M"])
    elif "L" in item:
        return [_deserialize_dynamodb_item(i) for i in item["L"]]
    elif "NULL" in item:
        return None
    return None


@tracer.capture_method
def update_task_status(
    job_id: str, task_id: str, from_status: str, to_status: str
) -> bool:
    """
    Update task status with conditional expression for atomic updates.

    Args:
        job_id: The job identifier
        task_id: The task identifier
        from_status: Current status (New, Waiting, Submitted, Running)
        to_status: Target status (Waiting, Submitted, Running, Complete)

    Returns:
        True if update succeeded, False if condition failed
    """
    from_attr = f"Status_{from_status}"
    to_attr = f"Status_{to_status}"
    timestamp = get_current_timestamp()

    try:
        table.update_item(
            Key={"JobId": job_id, "TaskId": task_id},
            UpdateExpression=f"SET #{to_attr} = :ts, UpdatedAt = :ts REMOVE #{from_attr}",
            ConditionExpression=f"attribute_exists(#{from_attr})",
            ExpressionAttributeNames={
                f"#{from_attr}": from_attr,
                f"#{to_attr}": to_attr,
            },
            ExpressionAttributeValues={":ts": timestamp},
        )
        logger.info(
            "Task status updated",
            job_id=job_id,
            task_id=task_id,
            from_status=from_status,
            to_status=to_status,
        )
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            logger.warning(
                "Conditional update failed - task status already changed",
                job_id=job_id,
                task_id=task_id,
            )
            return False
        raise


@tracer.capture_method
def handle_new_task(job_id: str, task_id: str, task_data: dict[str, Any]) -> None:
    """
    Handle a task that has transitioned to New status.

    Only submits tasks that belong to the current phase.
    Query submitted task count and compare against per-job sqsSubmitLimit.
    If under limit, submit to SQS and update to Submitted.
    If at/over limit, update to Waiting.

    Args:
        job_id: The job identifier
        task_id: The task identifier
        task_data: Task data from DynamoDB stream
    """
    # Get job header for limits and current phase
    header = get_job_header(job_id)
    if not header:
        logger.error("Job header not found", job_id=job_id)
        return

    # Check if task belongs to current phase
    current_phase = header.get("CurrentPhase", "default")
    task_phase_raw = task_data.get("Phase", {"S": "default"})
    # Handle both DynamoDB stream format {"S": "value"} and plain format
    task_phase = task_phase_raw.get("S", task_phase_raw) if isinstance(task_phase_raw, dict) else task_phase_raw
    
    if task_phase != current_phase:
        # Task is not in current phase, set to Waiting
        update_task_status(job_id, task_id, "New", "Waiting")
        logger.info(
            "Task set to waiting - not in current phase",
            job_id=job_id,
            task_id=task_id,
            task_phase=task_phase,
            current_phase=current_phase,
        )
        return

    limit = int(header.get("SqsSubmitLimit", 50))

    # Count currently submitted tasks
    submitted_count = count_submitted_tasks(job_id)
    logger.info(
        "Checking submission limit",
        job_id=job_id,
        task_id=task_id,
        submitted_count=submitted_count,
        limit=limit,
    )

    if submitted_count < limit:
        # Submit to SQS and update status
        send_to_sqs(job_id, task_id, task_data)
        update_task_status(job_id, task_id, "New", "Submitted")
    else:
        # Set to waiting
        update_task_status(job_id, task_id, "New", "Waiting")
        logger.info("Task set to waiting - at limit", job_id=job_id, task_id=task_id)


@tracer.capture_method
def get_oldest_waiting_task(job_id: str) -> dict[str, Any] | None:
    """
    Get the oldest waiting task for a job using GSI-Waiting.

    Args:
        job_id: The job identifier

    Returns:
        Oldest waiting task item or None
    """
    # Get job header for current phase
    header = get_job_header(job_id)
    current_phase = header.get("CurrentPhase", "default") if header else "default"
    
    response = table.query(
        IndexName="GSI-Waiting",
        KeyConditionExpression="JobId = :job_id",
        ExpressionAttributeValues={":job_id": job_id},
        ScanIndexForward=True,  # Ascending order by Status_Waiting timestamp
    )
    
    # Filter for tasks in current phase
    items = response.get("Items", [])
    for item in items:
        if item.get("Phase", "default") == current_phase:
            return item
    
    return None


@tracer.capture_method
def promote_waiting_task(job_id: str) -> bool:
    """
    Promote the oldest waiting task to submitted if under limit.

    Args:
        job_id: The job identifier

    Returns:
        True if a task was promoted, False otherwise
    """
    # Get job header for limits
    header = get_job_header(job_id)
    if not header:
        return False

    limit = int(header.get("SqsSubmitLimit", 50))

    # Count currently submitted tasks
    submitted_count = count_submitted_tasks(job_id)

    if submitted_count >= limit:
        logger.debug("Cannot promote - at limit", job_id=job_id)
        return False

    # Get oldest waiting task
    waiting_task = get_oldest_waiting_task(job_id)
    if not waiting_task:
        logger.debug("No waiting tasks to promote", job_id=job_id)
        return False

    task_id = waiting_task["TaskId"]

    # Get full task data for SQS message
    task_response = table.get_item(Key={"JobId": job_id, "TaskId": task_id})
    task_data = task_response.get("Item", {})

    # Convert to DynamoDB stream format for send_to_sqs
    task_data_stream = _convert_to_stream_format(task_data)

    # Update status from Waiting to Submitted
    if update_task_status(job_id, task_id, "Waiting", "Submitted"):
        send_to_sqs(job_id, task_id, task_data_stream)
        logger.info("Promoted waiting task", job_id=job_id, task_id=task_id)
        return True

    return False


def _convert_to_stream_format(item: dict) -> dict:
    """Convert a DynamoDB item to stream format with type descriptors."""
    result = {}
    for key, value in item.items():
        if isinstance(value, str):
            result[key] = {"S": value}
        elif isinstance(value, bool):
            # Check bool before int/float since bool is a subclass of int
            result[key] = {"BOOL": value}
        elif isinstance(value, (int, float)):
            result[key] = {"N": str(value)}
        elif isinstance(value, dict):
            result[key] = {"M": _convert_to_stream_format(value)}
        elif isinstance(value, list):
            result[key] = {"L": [_convert_item_to_stream(v) for v in value]}
        elif value is None:
            result[key] = {"NULL": True}
    return result


def _convert_item_to_stream(value: Any) -> dict:
    """Convert a single value to DynamoDB stream format."""
    if isinstance(value, str):
        return {"S": value}
    elif isinstance(value, bool):
        # Check bool before int/float since bool is a subclass of int
        return {"BOOL": value}
    elif isinstance(value, (int, float)):
        return {"N": str(value)}
    elif isinstance(value, dict):
        return {"M": _convert_to_stream_format(value)}
    elif isinstance(value, list):
        return {"L": [_convert_item_to_stream(v) for v in value]}
    elif value is None:
        return {"NULL": True}
    return {"S": str(value)}


@tracer.capture_method
def handle_running_transition(job_id: str, task_id: str) -> None:
    """
    Handle a task that has transitioned to Running status.

    When a task moves to Running, a slot may have freed up.
    Promote the oldest waiting task if under limit.

    Args:
        job_id: The job identifier
        task_id: The task identifier
    """
    logger.info("Handling running transition", job_id=job_id, task_id=task_id)
    promote_waiting_task(job_id)


@tracer.capture_method
def garbage_collect_task(job_id: str, task_id: str) -> None:
    """
    Remove sparse status attributes from completed task.

    Cleans up old status attributes to maintain sparse GSI integrity.

    Args:
        job_id: The job identifier
        task_id: The task identifier
    """
    try:
        # Remove all status attributes except Status_Complete
        table.update_item(
            Key={"JobId": job_id, "TaskId": task_id},
            UpdateExpression="REMOVE Status_New, Status_Waiting, Status_Submitted, Status_Running",
            ConditionExpression="attribute_exists(Status_Complete)",
        )
        logger.debug("Garbage collected task", job_id=job_id, task_id=task_id)
    except ClientError as e:
        if e.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
        logger.warning("Garbage collection skipped - task not complete", job_id=job_id, task_id=task_id)


@tracer.capture_method
def count_incomplete_tasks_in_phase(job_id: str, phase: str) -> int:
    """
    Count tasks in the current phase that are not yet complete.

    Args:
        job_id: The job identifier
        phase: The phase name

    Returns:
        Count of incomplete tasks in the phase
    """
    # Count tasks in each non-complete status for this phase
    incomplete_count = 0

    for gsi_name in ["GSI-New", "GSI-Waiting", "GSI-Submitted", "GSI-Running"]:
        response = table.query(
            IndexName=gsi_name,
            KeyConditionExpression="JobId = :job_id",
            FilterExpression="Phase = :phase",
            ExpressionAttributeValues={":job_id": job_id, ":phase": phase},
            Select="COUNT",
        )
        incomplete_count += response.get("Count", 0)

    return incomplete_count


@tracer.capture_method
def advance_to_next_phase(job_id: str, current_phase: str, phases: list[str]) -> bool:
    """
    Advance the job to the next phase and submit waiting tasks from the new phase.

    Args:
        job_id: The job identifier
        current_phase: Current phase name
        phases: List of all phases

    Returns:
        True if advanced to next phase, False if job is complete
    """
    try:
        current_index = phases.index(current_phase)
    except ValueError:
        logger.error("Current phase not found in phases list", current_phase=current_phase)
        return False

    if current_index >= len(phases) - 1:
        # This was the final phase
        return False

    next_phase = phases[current_index + 1]

    try:
        table.update_item(
            Key={"JobId": job_id, "TaskId": "HEADER"},
            UpdateExpression="SET CurrentPhase = :next_phase, UpdatedAt = :ts",
            ConditionExpression="CurrentPhase = :current_phase",
            ExpressionAttributeValues={
                ":next_phase": next_phase,
                ":current_phase": current_phase,
                ":ts": get_current_timestamp(),
            },
        )
        logger.info("Advanced to next phase", job_id=job_id, next_phase=next_phase)
        
        # Submit waiting tasks from the new phase
        _submit_waiting_tasks_for_phase(job_id, next_phase)
        
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            logger.warning("Phase already advanced", job_id=job_id)
            return False
        raise


@tracer.capture_method
def _submit_waiting_tasks_for_phase(job_id: str, phase: str) -> None:
    """
    Submit waiting tasks that belong to the specified phase.

    Args:
        job_id: The job identifier
        phase: The phase to submit tasks for
    """
    header = get_job_header(job_id)
    if not header:
        return
    
    limit = int(header.get("SqsSubmitLimit", 50))
    submitted_count = count_submitted_tasks(job_id)
    
    # Query all waiting tasks
    response = table.query(
        IndexName="GSI-Waiting",
        KeyConditionExpression="JobId = :job_id",
        ExpressionAttributeValues={":job_id": job_id},
        ScanIndexForward=True,
    )
    
    for item in response.get("Items", []):
        if submitted_count >= limit:
            break
            
        if item.get("Phase", "default") != phase:
            continue
            
        task_id = item["TaskId"]
        
        # Get full task data
        task_response = table.get_item(Key={"JobId": job_id, "TaskId": task_id})
        task_data = task_response.get("Item", {})
        task_data_stream = _convert_to_stream_format(task_data)
        
        if update_task_status(job_id, task_id, "Waiting", "Submitted"):
            send_to_sqs(job_id, task_id, task_data_stream)
            submitted_count += 1
            logger.info(
                "Submitted waiting task for new phase",
                job_id=job_id,
                task_id=task_id,
                phase=phase,
            )


@tracer.capture_method
def mark_job_complete(job_id: str) -> None:
    """
    Mark the job as complete.

    Args:
        job_id: The job identifier
    """
    try:
        table.update_item(
            Key={"JobId": job_id, "TaskId": "HEADER"},
            UpdateExpression="SET #s = :complete, UpdatedAt = :ts, CompletedAt = :ts",
            ConditionExpression="#s <> :complete",
            ExpressionAttributeNames={"#s": "Status"},
            ExpressionAttributeValues={
                ":complete": "COMPLETE",
                ":ts": get_current_timestamp(),
            },
        )
        logger.info("Job marked complete", job_id=job_id)
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            logger.debug("Job already marked complete", job_id=job_id)
        else:
            raise


@tracer.capture_method
def check_phase_completion(job_id: str) -> None:
    """
    Check if the current phase is complete and advance phases or mark job complete.

    Args:
        job_id: The job identifier
    """
    # Get job header
    header = get_job_header(job_id)
    if not header:
        logger.error("Job header not found for phase check", job_id=job_id)
        return

    current_phase = header.get("CurrentPhase", "default")
    phases = header.get("Phases", ["default"])

    # Count incomplete tasks in current phase
    incomplete_count = count_incomplete_tasks_in_phase(job_id, current_phase)

    logger.info(
        "Checking phase completion",
        job_id=job_id,
        current_phase=current_phase,
        incomplete_count=incomplete_count,
    )

    if incomplete_count > 0:
        # Phase not complete yet
        return

    # All tasks in current phase are complete
    if advance_to_next_phase(job_id, current_phase, phases):
        logger.info("Phase advanced", job_id=job_id, from_phase=current_phase)
        # Next phase tasks should already exist with Status_New
        # They will be picked up by the stream
    else:
        # Final phase complete - mark job as complete
        mark_job_complete(job_id)


@tracer.capture_method
def handle_complete_transition(job_id: str, task_id: str) -> None:
    """
    Handle a task that has transitioned to Complete status.

    Performs garbage collection, promotes waiting tasks, and checks phase completion.

    Args:
        job_id: The job identifier
        task_id: The task identifier
    """
    logger.info("Handling complete transition", job_id=job_id, task_id=task_id)

    # Garbage collect status attributes
    garbage_collect_task(job_id, task_id)

    # Promote waiting task if any
    promote_waiting_task(job_id)

    # Check if phase is complete
    check_phase_completion(job_id)


@tracer.capture_method
def process_record(record: dict[str, Any]) -> None:
    """
    Process a single DynamoDB stream record to detect status transitions.

    Args:
        record: DynamoDB stream record from EventBridge Pipes
    """
    event_name = record.get("eventName")
    dynamodb_data = record.get("dynamodb", {})
    new_image = dynamodb_data.get("NewImage", {})
    old_image = dynamodb_data.get("OldImage", {})

    # Extract keys
    job_id = new_image.get("JobId", {}).get("S")
    task_id = new_image.get("TaskId", {}).get("S")

    if not job_id or not task_id:
        logger.warning("Missing JobId or TaskId in record")
        return

    # Skip HEADER rows (should be filtered by EventBridge Pipes, but double-check)
    if task_id == "HEADER":
        logger.debug("Skipping HEADER row")
        return

    logger.info(
        "Processing record",
        event_name=event_name,
        job_id=job_id,
        task_id=task_id,
    )

    # Detect status transitions
    if "Status_New" in new_image and "Status_New" not in old_image:
        handle_new_task(job_id, task_id, new_image)
    elif "Status_Running" in new_image and "Status_Running" not in old_image:
        handle_running_transition(job_id, task_id)
    elif "Status_Complete" in new_image and "Status_Complete" not in old_image:
        handle_complete_transition(job_id, task_id)
    else:
        logger.debug(
            "No relevant status transition detected",
            job_id=job_id,
            task_id=task_id,
        )


@logger.inject_lambda_context
@tracer.capture_lambda_handler
def handler(event: dict[str, Any] | list[dict[str, Any]], context: LambdaContext) -> dict[str, Any]:
    """
    Main Lambda handler for processing DynamoDB stream events via EventBridge Pipes.

    Args:
        event: Event from EventBridge Pipes containing DynamoDB stream records.
               EventBridge Pipes sends records directly as a list, not wrapped in {"Records": [...]}.
        context: Lambda context

    Returns:
        Response with processing status
    """
    # EventBridge Pipes sends records directly as a list
    if isinstance(event, list):
        records = event
    else:
        # Fallback for direct DynamoDB stream invocation
        records = event.get("Records", [])

    logger.info("Submitter Lambda invoked", record_count=len(records))

    processed = 0
    errors = 0

    for record in records:
        try:
            process_record(record)
            processed += 1
        except Exception as e:
            errors += 1
            logger.exception(
                "Error processing record",
                error=str(e),
                record=record,
            )

    logger.info("Processing complete", processed=processed, errors=errors)

    return {
        "statusCode": 200,
        "body": json.dumps({"processed": processed, "errors": errors}),
    }