import logging, json
from typing import Dict, Any
from edge.building_blocks.DataLineageOps import DataLineageOps
from edge.building_blocks.ReaderWriter import AWSManager
from edge.building_blocks.ConfigLoader import loadEnvironmentConfig
from edge.building_blocks.StepFunctionInvoker import StepFunctionInvoker
from edge.building_blocks.Logger import Logger
from edge.building_blocks.ExitCodesConstant import ExitCodesConstant
from edge.building_blocks.db.pipeline_data_access import PipelineDataAccess


# Import required classes
from FileTypeIdentifier import FileTypeIdentifier
from PipelineDataProcessor import PipelineDataProcessor

logger = Logger.get_logger(__name__)

class Handler:

    def __init__(self):
        self.config = loadEnvironmentConfig()
        self.aws_manager = AWSManager()
        self.pipeline_data = PipelineDataAccess()
        # self.data_lineage_ops = DataLineageOps()
        self.returning_data = None
        self.exit_codes = ExitCodesConstant()

        self.file_type_identifier = FileTypeIdentifier(self.config, self.exit_codes)
        self.step_function_invoker = StepFunctionInvoker(self.aws_manager)
        self.pipeline_processor = PipelineDataProcessor(self.config)

    def lambda_handler(self, event: Dict[str, Any], context: Any) -> Dict[str, Any]:

        logger.info("Lambda triggered via SQS for identifying the file type of input JSON")
        pipeline_id = self.config["FILE_TYPE_IDENTIFICATION_ID"]
        stages = self.pipeline_data.get_pipeline_stages(pipeline_id)

        for stage in stages:
            stg_name = stage.get('stg_nm')
            stg_seq = stage.get('stg_seq')
            # sqs_data = self.sqs_object.receive_message()
            sqs_data = json.loads(event["Records"][0]["body"])
            # Create and write pipeline stage data
            ppln_stg_data = self.pipeline_processor.create_pipeline_stage_data(pipeline_id, stg_name, stg_seq)
            step_run_id = self.pipeline_processor.write_pipeline_stage_status(ppln_stg_data)

            # Get target run ID and pipeline stage stats
            target_run_id = sqs_data[self.config["pipeline_01_schema_validation"]]['run_id']
            ppln_stg_sts_data = self.pipeline_processor.get_pipeline_stage_status(target_run_id)

            json_string = ppln_stg_sts_data.get('src_file_chunk_desc')
            parsed_data = json.loads(json_string)

            # Identify file type using the FileTypeIdentifier
            file_type, exit_code = self.file_type_identifier.identify_file_type(parsed_data)
            logger.info(f"Uploaded file name {ppln_stg_sts_data.get('src_file_name')} and Type is {file_type}")

            # Create decision parameters
            decsn_params_data = self.file_type_identifier.create_decision_params(
                parsed_data, file_type, exit_code
            )

            # Write decision parameters
            self.pipeline_processor.write_decision_params(step_run_id, pipeline_id, stg_seq, decsn_params_data, exit_code)

            # Extract file information
            file_info = self.pipeline_processor.extract_file_info(ppln_stg_sts_data)

            # Update pipeline stage status
            self.pipeline_processor.update_pipeline_stage_status(
                step_run_id, file_info, decsn_params_data
            )

            # Create returning data
            self.returning_data = self.pipeline_processor.create_returning_data(
                sqs_data, step_run_id, pipeline_id, stg_seq
            )

            # get_state_machines = self.aws_manager.stepfunctions_client.list_state_machines(
            #     maxResults=123
            #     # nextToken='string' # Only if you have a nextToken from a previous call
            # )

            # state_machine_arns = [sm['stateMachineArn'] for sm in get_state_machines['stateMachines']]
            # logging.info("State Machine ARNs--->", state_machine_arns[0])
            # Invoke Step Function
            logging.info("arn====>")
            self.step_function_invoker.invoke_step_function_with_data(
                self.config["pipeline_03_step_function_ARN"],
                self.returning_data
            )

            # Prepare final response
            self.returning_data = {
                "statusCode": 200,
                "body": json.dumps({
                    "message": "Processed SQS messages.",
                    "exit_code": exit_code,
                    "data": sqs_data
                })
            }
        return self.returning_data

def lambda_handler(event, context):
    print("Under handler code")
    handler = Handler()
    handler.lambda_handler(event, context)

if __name__ == '__main__':

    in_data = {
        "Records": [
            {
                "messageId": "19dd0b57-b21e-4ac1-bd88-01bbb068cb78",
                "receiptHandle": "MessageReceiptHandle",
                "body": "{\n\"ppln_01_schema_verification\":\n{\"run_id\": 9216, \"ppln_id\": 1, \"stg_seq\": 2, \"s3_path\": \"s3://edge-834-parsed-json-s3-669773239353-us-east-1/AC1NEM219.json\"}\n}",
                "attributes": {
                    "ApproximateReceiveCount": "1",
                    "SentTimestamp": "1523232000000",
                    "SenderId": "123456789012",
                    "ApproximateFirstReceiveTimestamp": "1523232000001"
                },
                "messageAttributes": {},
                "md5OfBody": "7b270e59b47ff90a553787216d55d91d",
                "eventSource": "aws:sqs",
                "eventSourceARN": "arn:aws:sqs:us-east-1:123456789012:MyQueue",
                "awsRegion": "us-east-1"
            }
        ]
    }
    a = Handler()
    a.lambda_handler(in_data, None)