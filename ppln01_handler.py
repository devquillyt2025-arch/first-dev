import json
from typing import Dict, Any
from datetime import datetime, timezone
import os

from CompletenessCheck import CompletenessCheck
from edge.building_blocks.DataLineageOps import DataLineageOps
from edge.building_blocks.ReaderWriter import SQSClient, S3ReaderWriter
from edge.building_blocks.ConfigLoader import loadEnvironmentConfig
from edge.building_blocks.Logger import logger
from edge.building_blocks.ExitCodesConstant import ExitCodesConstant
from edge.building_blocks.db.pipeline_data_access import PipelineDataAccess

logger = logger.get_logger(__name__)

class Handler:
    def __init__(self):
        # Initialize pipeline components
        self.reader = Reader()
        self.validator = CompletenessCheck()
        self.sqs_sender = SendToSQS()
        self.pipeline_data = PipelineDataAccess()
        self.config = loadEnvironmentConfig()

def lambda_handler(self, event, context) -> Dict[str, Any]:
    """
    Entry point for the Lambda function that orchestrates a multi-stage EDI processing pipeline.

    This method performs the following steps:
    1. Extracts S3 bucket and object key from the event payload.
    2. Constructs the full S3 path and retrieves pipeline configuration.
    3. Fetches pipeline stages and executes them in sequence:
        - Stage 1: Reads EDI data from S3.
        - Stage 2: Validates EDI data using completeness rules.
        - Stage 3: Pushes validated data to SQS.
    4. Returns a success response with the run_id or a failure message.

    Args:
        event (dict): AWS Lambda event payload containing S3 trigger data.
        context (LambdaContext): AWS Lambda context object.

    Returns:
        dict: A response dictionary with statusCode and body.
    """

    try:
        logger.info("Lambda triggered. Starting multi-stage EDI pipeline.")

        # Step 1: Extract S3 event details
        record = event['Records'][0]
        bucket_name = record['s3']['bucket']['name']
        object_key = record['s3']['object']['key']

        # Ensure correct prefix
        expected_prefix = "json/"
        if not object_key.startswith(expected_prefix):
            object_key = expected_prefix + object_key

        s3_path = f"s3://{bucket_name}/{object_key}"
        logger.info(f"Resolved S3 path: {s3_path}")

        # Step 2: Load pipeline configuration
        pipeline_id = self.config['VALIDATE_SCHEMA_PIPELINE_ID']
        logger.info(f"Pipeline ID: {pipeline_id}")

        stages = self.pipeline_data.get_pipeline_stages(pipeline_id)

        # Sort stages by sequence
        sorted_stages = sorted(stages, key=lambda s: s.get('stg_seq'))
        logger.info(f"Pipeline stages: {sorted_stages}")

        # Step 3: Execute pipeline stages
        edi_data = None
        ppln_01_schema_verification_data = None

        for stage in sorted_stages:
            stage_name = stage.get('stg_nm')
            stage_sequence = stage.get('stg_seq')
            logger.info(f"Executing stage {stage_sequence}: {stage_name}")

            if stage_sequence == 1:
                # Read EDI data from S3
                result = self.reader.read_from_s3(pipeline_id, stage_name, stage_sequence, s3_path)
                edi_data = result["edi_data"]
                s3_file_data = result["s3_file_data"]
                logger.info("Stage 1 completed: EDI data read from S3.")

            elif stage_sequence == 2:
                # Validate EDI data
                if not edi_data:
                    raise ValueError("EDI data missing before validation.")

                result = self.validator.completeness_check(
                    edi_data, pipeline_id, stage_name, stage_sequence, s3_file_data
                )

                ppln_01_schema_verification_data = result["ppln_01_schema_verification_data"]
                s3_file_data = result["s3_file_data"]
                logger.info("Stage 2 completed: EDI data validated.")

            elif stage_sequence == 3:
                # Push validated data to SQS
                if not ppln_01_schema_verification_data:
                    raise ValueError("Validated EDI data missing before SQS push.")
                
                self.sqs_sender.push_to_queue(
                    ppln_01_schema_verification_data, pipeline_id, stage_name, stage_sequence, s3_file_data
                )
                logger.info("Stage 3 completed: EDI data pushed to SQS.")

            else:
                logger.warning(f"Unknown stage_sequence {stage_sequence}. Skipping.")

        # Step 4: Return success response
        return {
            "statusCode": 200,
            "body": {
                "message": "All stages executed successfully.",
                "run_id": ppln_01_schema_verification_data["ppln_01_schema_verification"]["run_id"] 
                            if ppln_01_schema_verification_data else None
            }
        }

    except Exception as e:
        # Step 5: Handle unexpected errors
        logger.error(f"Error during EDI processing: {str(e)}")
        return {
            "statusCode": 500,
            "body": f"EDI processing failed: {str(e)}"
        }


# S3 reader class
class Reader:
    def __init__(self):
        # Initialize dependencies
        self.s3_reader = S3ReaderWriter()
        self.pipeline_data = PipelineDataAccess()
        self.config = loadEnvironmentConfig()
        self.exit_codes = ExitCodesConstant()

    def read_from_s3(self, pipeline_id, stage_name, stage_sequence, s3_path):
        """
        Reads EDI data from S3 and updates pipeline lineage and decision tracking.

        This method performs the following steps:
        1. Inserts an 'In Progress' status for the current pipeline stage.
        2. Reads and parses the JSON file from the specified S3 path.
        3. Constructs EDI and chunk file paths and names based on the JSON file name.
        4. Updates the pipeline stage status to 'Success' or 'Failure'.
        5. Inserts a decision parameter record indicating success or failure.
        6. Returns the parsed EDI data and constructed file metadata.

        Args:
            pipeline_id (str): Identifier for the pipeline.
            stage_name (str): Name of the current stage.
            stage_sequence (int): Sequence number of the stage in the pipeline.
            s3_path (str): S3 path to the JSON file containing EDI data.

        Returns:
            dict: A dictionary containing:
                - edi_data: Parsed EDI data from the JSON file.
                - s3_file_data: Metadata including file names and paths for EDI and chunk files.

        Raises:
            Exception: If reading from S3 or lineage updates fail.
        """
        logger.info("Starting EDI read from S3")

        method_metadata = {
            "class": "Reader",
            "method": "read_from_s3"
        }

        success_exit_code = self.exit_codes["S3_READ_SUCCESS"]
        fail_exit_code = self.exit_codes["S3_READ_FAILURE"]

        # Step 1: Insert initial stage status
        stage_result = self.pipeline_data.create_stage_execution(
            ppln_id=pipeline_id,
            stg_name=stage_name,
            stg_seq=stage_sequence,
            status="In Progress",
            start_time=datetime.now(timezone.utc),
            date_id=datetime.now(timezone.utc).strftime("%Y%m%d")
        )
        
        run_id = stage_result["run_id"]

        logger.info(f"Stage run_id: {run_id}")

        try:
            # Step 2: Read JSON from S3
            result = self.s3_reader.read_json(s3_path)
            edi_data = result.get("edi_data", {})
            json_s3_path = result.get("json_s3_path", "")
            json_file_name = result.get("json_file_name", "")

            # Step 3: Construct EDI and chunk file paths
            bucket = json_s3_path.split("/")[2]
            base_name = json_file_name.replace(".json", "")
            edi_base_name = base_name.rsplit("_", 1)[0]

            edi_file_name = f"{edi_base_name}.edi"
            edi_chunk_file_name = f"{base_name}.edi"

            edi_s3_path = f"s3://{bucket}/edi/{edi_file_name}"
            edi_chunk_s3_path = f"s3://{bucket}/edi-chunk/{edi_chunk_file_name}"

            logger.info(f"Constructed file paths: edi_s3_path, edi_chunk_s3_path")

            # Step 4: Update stage status to Success
            self.pipeline_data.update_stage_execution(
                run_id=run_id,
                status="Success",
                end_time=datetime.now(timezone.utc),
                src_file_name=json_file_name,
                src_file_path=json_s3_path,
                src_file_chunk_name=json_file_name,
                src_file_chunk_path=json_s3_path,
                date_id=datetime.now(timezone.utc).strftime("%Y%m%d")
            )

            decision_param_data = {
                **success_exit_code,
                "data": []
            }

            # Step 5: Insert success decision param
            self.pipeline_data.create_decision_params(
                run_id=run_id,
                pipeline_id=pipeline_id,
                stg_seq=stage_sequence,
                method_name=json.dumps(method_metadata),
                params=decision_param_data
            )

            # Step 6: Build return payload
            s3_file_data = {
                "json_s3_path": json_s3_path,
                "edi_s3_path": edi_s3_path,
                "edi_file_name": edi_file_name,
                "edi_chunk_s3_path": edi_chunk_s3_path,
                "edi_chunk_file_name": edi_chunk_file_name
            }

            logger.info("EDI read from S3 completed successfully")
            return {
                "edi_data": edi_data,
                "s3_file_data": s3_file_data
            }

        except Exception as e:
            # Step 7: Handle failure to read from S3
            logger.error(f"Failed to read from S3: {e}")

            # Failure metadata setup
            #failure_metadata = {
            #   "exit_code": fail_exit_code,
            #   "reason": "Reading from S3 failed",
            #   }

            self.pipeline_data.update_stage_execution(
                run_id,
                status="Failure",
                end_time=datetime.now(timezone.utc)
            )

            decision_param_data = {
                **fail_exit_code,
                "data": []
            }

            self.pipeline_data.create_decision_params(
                run_id=run_id,
                pipeline_id=pipeline_id,
                stg_seq=stage_sequence,
                method_name=json.dumps(method_metadata),
                params=decision_param_data
            )
            logger.error(f"Failed to insert failure decision param: {e}")
            raise e

# Push to SQS
class SendToSQS:
    def __init__(self):
        # Initialize dependencies
        self.dispatcher = SQSClient()
        self.pipeline_data = PipelineDataAccess()
        self.config = loadEnvironmentConfig()
        self.exit_codes = ExitCodesConstant()

    def push_to_queue(self, ppln_01_schema_verification_data, pipeline_id, stage_name, stage_sequence, s3_file_data):
        """
        Sends EDI metadata to an SQS queue and updates pipeline lineage and decision tracking.

        This method performs the following steps:
        1. Inserts an 'In Progress' status for the current pipeline stage.
        2. Sends the schema verification payload to the configured SQS queue.
        3. Updates the pipeline stage status to 'Success' or 'Failure' based on the outcome.
        4. Inserts a decision parameter record indicating success or failure.

        Args:
            ppln_01_schema_verification_data (dict): Payload to be sent to SQS.
            pipeline_id (str): Identifier for the pipeline.
            stage_name (str): Name of the current stage.
            stage_sequence (int): Sequence number of the stage in the pipeline.
            s3_file_data (dict): Dictionary containing S3 file metadata.
                Expected keys:
                - edi_file_name
                - edi_s3_path
                - edi_chunk_file_name
                - edi_chunk_s3_path
        
        Raises:
            Exception: If message dispatch or lineage updates fail.
        """
        logger.info("Starting EDI dispatch to SQS")

        method_metadata = {
            "class": "SendToSQS",
            "method": "push_to_queue"
        }

        success_exit_code = self.exit_codes["PUSH_TO_QUEUE_SUCCESS"]
        fail_exit_code = self.exit_codes["PUSH_TO_QUEUE_FAILURE"]

        # Step 1: Insert initial stage status
        stage_result = self.pipeline_data.create_stage_execution(
            ppln_id=pipeline_id,
            stg_name=stage_name,
            stg_seq=stage_sequence,
            status="In Progress",
            start_time=datetime.now(timezone.utc),
            src_file_name=s3_file_data["json_s3_path"].split("/")[-1],
            src_file_path=s3_file_data["json_s3_path"],
            src_file_chunk_name=s3_file_data["json_s3_path"].split("/")[-1],
            src_file_chunk_path=s3_file_data["json_s3_path"],
            date_id=datetime.now(timezone.utc).strftime("%Y%m%d")
        )

        run_id = stage_result["run_id"]

        logger.info(f"Stage run_id: {run_id}")

        try:
            # Step 2: Send message to SQS
            logger.info("Dispatching payload to SQS")
            response = self.dispatcher.send_message(ppln_01_schema_verification_data)
            logger.info(f"Message sent to SQS. RunID: {run_id}, Response")

            # Step 3: Update stage status to Success
            self.pipeline_data.update_stage_execution(
                run_id,
                status="Success",
                end_time=datetime.now(timezone.utc)
            )

            decision_param_data = {
                **success_exit_code,
                "data": []
            }

            # Step 4: Insert success decision param
            self.pipeline_data.create_decision_params(
                run_id=run_id,
                pipeline_id=pipeline_id,
                stg_seq=stage_sequence,
                method_name=json.dumps(method_metadata),
                params=decision_param_data
            )

        except Exception as e:
            # Step 5: Handle failure to push to SQS
            logger.error(f"Failed to push to SQS: {str(e)}")

            # Update stage status to Failure
            self.pipeline_data.update_stage_execution(
                run_id,
                status="Failure",
                end_time=datetime.now(timezone.utc)
            )

            decision_param_data = {
                **fail_exit_code,
                "data": []
            }

            # Insert failure decision param
            self.pipeline_data.create_decision_params(
                run_id=run_id,
                pipeline_id=pipeline_id,
                stg_seq=stage_sequence,
                method_name=json.dumps(method_metadata),
                params=decision_param_data
            )
            logger.error(f"Failed to insert failure decision param: {e}")
            raise e

def lambda_handler(event, context):
    return Handler().lambda_handler(event, context)

if __name__ == "__main__":
    event = {
        "Records": [
            {
                "eventVersion": "2.0",
                "eventSource": "aws:s3",
                "awsRegion": "us-east-1",
                "eventTime": "2025-01-01T00:00:00.000Z",
                "eventName": "ObjectCreated:Put",
                "userIdentity": {
                    "principalId": "EXAMPLE"
                },
                "requestParameters": {
                    "sourceIPAddress": "127.0.0.1"
                },
                "responseElements": {
                    "x-amz-request-id": "EXAMPLE123456789",
                    "x-amz-id-2": "EXAMPLE123/5678abcdefghijklambdalsawesome/mnopqrstuvwxyzABCDEFGH"
                },
                "s3": {
                    "s3SchemaVersion": "1.0",
                    "configurationId": "testConfigRule",
                    "bucket": {
                        "name": "edge-834-parsed-json-s3-669773239353-us-east-1",
                        "ownerIdentity": {
                            "principalId": "EXAMPLE"
                        },
                        "arn": "arn:aws:s3:::edge-834-parsed-json-s3-669773239353-us-east-1"
                    },
                    "object": {
                        "key": "json/NEM537_02ENRlcnotfound.json", #+ve scenario
                        #"key": "json/20250905-030303-834-01.json", #-ve scenario
                        "size": 1024,
                        "eTag": "0123456789abcdef0123456789abcdef",
                        "sequencer": "0A1B2C3D4E5F678901"
                    }
                }
            }
        ]
    }

    handler = Handler()
    handler.lambda_handler(event, None)