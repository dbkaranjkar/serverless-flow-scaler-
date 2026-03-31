"""
End-to-End Integration Test for Scaler Framework.

This script tests the complete job processing pipeline:
1. Creates a multi-phase job via the API
2. Polls job status until complete or timeout
3. Verifies all tasks reached Complete status
4. Verifies phases were executed in order

Requirements: NFR-8.3

Usage:
    API_ENDPOINT=https://your-api-endpoint.execute-api.region.amazonaws.com/prod \
    python -m pytest tests/integration/test_e2e.py -v

Environment Variables:
    API_ENDPOINT: Required. The API Gateway endpoint URL
    E2E_TIMEOUT: Optional. Timeout in seconds (default: 600 = 10 minutes)
    E2E_POLL_INTERVAL: Optional. Poll interval in seconds (default: 5)
"""

import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from typing import Any

import requests

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger(__name__)


# Configuration from environment variables
API_ENDPOINT = os.environ.get("API_ENDPOINT", "").rstrip("/")
E2E_TIMEOUT = int(os.environ.get("E2E_TIMEOUT", "600"))  # Default 10 minutes
E2E_POLL_INTERVAL = int(os.environ.get("E2E_POLL_INTERVAL", "5"))  # Default 5 seconds


class IntegrationTestError(Exception):
    """Custom exception for integration test failures."""

    pass


def create_job(
    job_name: str,
    phases: list[str],
    tasks: list[dict[str, Any]],
    sqs_submit_limit: int = 50,
    max_containers: int = 10,
) -> dict[str, Any]:
    """
    Create a multi-phase job via the API.

    Args:
        job_name: Human-readable name for the job
        phases: Ordered list of phase names
        tasks: List of task definitions with phase and payload
        sqs_submit_limit: Max concurrent submitted tasks
        max_containers: Max Fargate containers

    Returns:
        API response containing jobId and taskCount

    Raises:
        IntegrationTestError: If job creation fails
    """
    if not API_ENDPOINT:
        raise IntegrationTestError(
            "API_ENDPOINT environment variable is not set. "
            "Please set it to your deployed API Gateway endpoint."
        )

    url = f"{API_ENDPOINT}/jobs"
    payload = {
        "jobName": job_name,
        "phases": phases,
        "tasks": tasks,
        "sqsSubmitLimit": sqs_submit_limit,
        "maxContainers": max_containers,
    }

    logger.info(f"Creating job: {job_name}")
    logger.info(f"  Phases: {phases}")
    logger.info(f"  Task count: {len(tasks)}")
    logger.info(f"  SQS submit limit: {sqs_submit_limit}")
    logger.info(f"  Max containers: {max_containers}")

    try:
        response = requests.post(
            url,
            json=payload,
            headers={"Content-Type": "application/json"},
            timeout=30,
        )
        response.raise_for_status()
        result = response.json()
        logger.info(f"Job created successfully: {result['jobId']}")
        logger.info(f"  Tasks created: {result['taskCount']}")
        return result
    except requests.exceptions.RequestException as e:
        error_msg = f"Failed to create job: {e}"
        if hasattr(e, "response") and e.response is not None:
            error_msg += f" - Response: {e.response.text}"
        logger.error(error_msg)
        raise IntegrationTestError(error_msg) from e


def get_job_status(job_id: str) -> dict[str, Any]:
    """
    Get the current status of a job.

    Args:
        job_id: The job UUID

    Returns:
        Job status including taskCounts and currentPhase

    Raises:
        IntegrationTestError: If status retrieval fails
    """
    if not API_ENDPOINT:
        raise IntegrationTestError("API_ENDPOINT environment variable is not set.")

    url = f"{API_ENDPOINT}/jobs/{job_id}"

    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.RequestException as e:
        error_msg = f"Failed to get job status: {e}"
        if hasattr(e, "response") and e.response is not None:
            error_msg += f" - Response: {e.response.text}"
        logger.error(error_msg)
        raise IntegrationTestError(error_msg) from e


def poll_job_status(
    job_id: str,
    timeout_seconds: int = E2E_TIMEOUT,
    poll_interval: int = E2E_POLL_INTERVAL,
) -> dict[str, Any]:
    """
    Poll job status until complete or timeout.

    Args:
        job_id: The job UUID
        timeout_seconds: Maximum time to wait for completion
        poll_interval: Seconds between status checks

    Returns:
        Final job status

    Raises:
        IntegrationTestError: If job doesn't complete within timeout
    """
    logger.info(f"Polling job status: {job_id}")
    logger.info(f"  Timeout: {timeout_seconds} seconds")
    logger.info(f"  Poll interval: {poll_interval} seconds")

    start_time = time.time()
    last_status_log = None
    poll_count = 0

    while True:
        elapsed = time.time() - start_time
        if elapsed > timeout_seconds:
            raise IntegrationTestError(
                f"Job {job_id} did not complete within {timeout_seconds} seconds. "
                f"Last status: {last_status_log}"
            )

        poll_count += 1
        status = get_job_status(job_id)
        task_counts = status.get("taskCounts", {})
        current_phase = status.get("currentPhase", "unknown")
        job_status = status.get("status", "unknown")

        # Create status summary for logging
        status_summary = (
            f"Phase: {current_phase}, Status: {job_status}, "
            f"Tasks - New: {task_counts.get('new', 0)}, "
            f"Waiting: {task_counts.get('waiting', 0)}, "
            f"Submitted: {task_counts.get('submitted', 0)}, "
            f"Running: {task_counts.get('running', 0)}, "
            f"Complete: {task_counts.get('complete', 0)}"
        )

        # Log progress periodically or when status changes
        if status_summary != last_status_log:
            logger.info(f"[Poll #{poll_count}, {elapsed:.1f}s] {status_summary}")
            last_status_log = status_summary

        # Check if job is complete
        if job_status == "COMPLETE":
            logger.info(f"Job completed after {elapsed:.1f} seconds ({poll_count} polls)")
            return status

        # Check for failed status
        if job_status == "FAILED":
            raise IntegrationTestError(f"Job {job_id} failed. Status: {status}")

        time.sleep(poll_interval)


def verify_all_tasks_complete(job_status: dict[str, Any]) -> bool:
    """
    Verify all tasks reached Complete status.

    Args:
        job_status: The final job status from the API

    Returns:
        True if all tasks are complete

    Raises:
        IntegrationTestError: If not all tasks are complete
    """
    task_counts = job_status.get("taskCounts", {})

    new_count = task_counts.get("new", 0)
    waiting_count = task_counts.get("waiting", 0)
    submitted_count = task_counts.get("submitted", 0)
    running_count = task_counts.get("running", 0)
    complete_count = task_counts.get("complete", 0)

    total_incomplete = new_count + waiting_count + submitted_count + running_count

    logger.info("Verifying all tasks complete:")
    logger.info(f"  Complete: {complete_count}")
    logger.info(f"  Incomplete (new/waiting/submitted/running): {total_incomplete}")

    if total_incomplete > 0:
        raise IntegrationTestError(
            f"Not all tasks completed. "
            f"Complete: {complete_count}, "
            f"New: {new_count}, Waiting: {waiting_count}, "
            f"Submitted: {submitted_count}, Running: {running_count}"
        )

    if complete_count == 0:
        raise IntegrationTestError("No tasks were completed.")

    logger.info(f"All {complete_count} tasks completed successfully")
    return True


def verify_phase_order(
    job_status: dict[str, Any],
    expected_phases: list[str],
) -> bool:
    """
    Verify phases were executed in the expected order.

    For a completed job, the current phase should be the last phase
    in the expected phases list.

    Args:
        job_status: The final job status from the API
        expected_phases: The ordered list of phases that should have executed

    Returns:
        True if phases executed in order

    Raises:
        IntegrationTestError: If phase order is incorrect
    """
    current_phase = job_status.get("currentPhase")
    job_phases = job_status.get("phases", [])
    job_status_value = job_status.get("status")

    logger.info("Verifying phase order:")
    logger.info(f"  Expected phases: {expected_phases}")
    logger.info(f"  Job phases: {job_phases}")
    logger.info(f"  Current phase: {current_phase}")
    logger.info(f"  Job status: {job_status_value}")

    # Verify the job has the expected phases
    if job_phases != expected_phases:
        raise IntegrationTestError(
            f"Job phases don't match expected. "
            f"Expected: {expected_phases}, Got: {job_phases}"
        )

    # For a completed job, current phase should be the last phase
    if job_status_value == "COMPLETE":
        expected_final_phase = expected_phases[-1]
        if current_phase != expected_final_phase:
            raise IntegrationTestError(
                f"Final phase mismatch. "
                f"Expected: {expected_final_phase}, Got: {current_phase}"
            )
        logger.info(f"Phase order verified: completed at final phase '{current_phase}'")
    else:
        # Job not complete, verify current phase is in the expected list
        if current_phase not in expected_phases:
            raise IntegrationTestError(
                f"Current phase '{current_phase}' not in expected phases: {expected_phases}"
            )
        logger.info(f"Phase order verified: currently at phase '{current_phase}'")

    return True


def run_e2e_test() -> dict[str, Any]:
    """
    Run the complete end-to-end integration test.

    Returns:
        Test results summary

    Raises:
        IntegrationTestError: If any test step fails
    """
    test_start = datetime.now(timezone.utc)
    logger.info("=" * 60)
    logger.info("Starting End-to-End Integration Test")
    logger.info(f"  API Endpoint: {API_ENDPOINT}")
    logger.info(f"  Timeout: {E2E_TIMEOUT} seconds")
    logger.info(f"  Poll Interval: {E2E_POLL_INTERVAL} seconds")
    logger.info(f"  Start Time: {test_start.isoformat()}")
    logger.info("=" * 60)

    # Define test job with multiple phases
    phases = ["discover", "process", "validate"]
    tasks = [
        # Phase 1: discover
        {"phase": "discover", "payload": {"action": "scan", "target": "source-1"}},
        {"phase": "discover", "payload": {"action": "scan", "target": "source-2"}},
        # Phase 2: process
        {"phase": "process", "payload": {"action": "transform", "item": "data-1"}},
        {"phase": "process", "payload": {"action": "transform", "item": "data-2"}},
        {"phase": "process", "payload": {"action": "transform", "item": "data-3"}},
        # Phase 3: validate
        {"phase": "validate", "payload": {"action": "verify", "check": "integrity"}},
    ]

    job_name = f"E2E-Test-{test_start.strftime('%Y%m%d-%H%M%S')}"

    # Step 1: Create the job
    logger.info("\n--- Step 1: Create Multi-Phase Job ---")
    create_result = create_job(
        job_name=job_name,
        phases=phases,
        tasks=tasks,
        sqs_submit_limit=10,
        max_containers=5,
    )
    job_id = create_result["jobId"]

    # Step 2: Poll until complete
    logger.info("\n--- Step 2: Poll Job Status Until Complete ---")
    final_status = poll_job_status(job_id)

    # Step 3: Verify all tasks complete
    logger.info("\n--- Step 3: Verify All Tasks Complete ---")
    verify_all_tasks_complete(final_status)

    # Step 4: Verify phase order
    logger.info("\n--- Step 4: Verify Phase Order ---")
    verify_phase_order(final_status, phases)

    # Test complete
    test_end = datetime.now(timezone.utc)
    duration = (test_end - test_start).total_seconds()

    logger.info("\n" + "=" * 60)
    logger.info("End-to-End Integration Test PASSED")
    logger.info(f"  Job ID: {job_id}")
    logger.info(f"  Duration: {duration:.1f} seconds")
    logger.info(f"  End Time: {test_end.isoformat()}")
    logger.info("=" * 60)

    return {
        "status": "PASSED",
        "job_id": job_id,
        "job_name": job_name,
        "duration_seconds": duration,
        "phases": phases,
        "task_count": len(tasks),
        "final_status": final_status,
    }


# Pytest test function
def test_e2e_multi_phase_job():
    """
    Pytest test case for end-to-end multi-phase job processing.

    Validates: NFR-8.3 - Integration test script SHALL create multi-phase job,
    poll until complete, verify all tasks completed, verify phase order.
    """
    if not API_ENDPOINT:
        import pytest
        pytest.skip("API_ENDPOINT environment variable not set")

    result = run_e2e_test()
    assert result["status"] == "PASSED"
    assert result["job_id"] is not None
    assert result["final_status"]["status"] == "COMPLETE"


# Allow running as standalone script
if __name__ == "__main__":
    try:
        result = run_e2e_test()
        print(f"\nTest Result: {json.dumps(result, indent=2, default=str)}")
        sys.exit(0)
    except IntegrationTestError as e:
        logger.error(f"\nTest FAILED: {e}")
        sys.exit(1)
    except Exception as e:
        logger.exception(f"\nUnexpected error: {e}")
        sys.exit(2)
