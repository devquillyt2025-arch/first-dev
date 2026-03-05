
# Pipeline 3: Enrollment Components
# This Lambda function orchestrates the second stage of the EDI file processing pipeline.
# It enriches incoming data with cross-reference metadata and appends results to the event payload.

import boto3,logging
from datetime import datetime
from edge.building_blocks.CrossReferenceModule import CrossReferenceModule, EnrollmentSourceProductResolver, DoNotUseEnrollmentCrosswalk
from edge.building_blocks.DatalineageOps import DatalineageOps
from edge.building_blocks.ReaderWritter import S3ReaderWritter
from edge.building_blocks.ConfigLoader import loadEnvironmentConfig
from edge.building_blocks.ExitCodesConstant import ExitCodesConstant
from edge.building_blocks.db.pipeline_data_access import PipelineDataAccess

# Initialize logging to capture operational events and audit trail
logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

class Handler:
    def __init__(self):
        self.s3reader_writer = S3ReaderWritter()
        self.crossref = CrossReferenceModule()
        self.enl_src_prod = EnrollmentSourceProductResolver()
        self.dnu_resolve = DoNotUseEnrollmentCrosswalk()
        self.config = loadEnvironmentConfig()
        self.data_lineage_ops = DatalineageOps()
        self.error_data = {}
        self.exit_codes = ExitCodesConstant()
        self.pipeline_data = PipelineDataAccess()

    def lambda_handler(self, event, context):
        # Extract output from previous pipeline (Pipeline 2: File Type Identification)
        run_id = 0
        pipeline_id = self.config['ppln_03_enrollment_components']
        stages = self.pipeline_data.get_pipeline_stages(pipeline_id)
        
        sorted_stages = sorted(stages, key=lambda s: s.get('stg_seq'), reverse=0)
        stg_name = sorted_stages[1].get('stg_nm')
        stg_seq = sorted_stages[1].get('stg_seq')
        
        ppln_02 = event.get("sqs_data").get("ppln_02_file_type_identification", {})
        run_id = ppln_02.get("run_id")
        s3_path = ppln_02.get("s3_path")
        
        try:
            self.edi_data = self.s3reader_writer.readJson(s3_path)
            self.edi_dat = self.edi_data["json_file_name"]
            self.edi_data = self.edi_data.get("edi_data")
        except Exception as e:
            self.error_data = self.exit_codes['S3_READ_FAILURE']
            run_id = self._insert_ppln_stg_status(pipeline_id, stg_name, stg_seq, "Failed", self.error_data)
            logging.error(f"{e}")
            raise ValueError(f"{self.error_data}")
            
        # Validate presence of run_id to ensure pipeline continuity
        if not isinstance(ppln_02, dict):
            self.error_data = self.exit_codes['UPSTREAM_DATA_FETCH_FAILURE']
            run_id = self._insert_ppln_stg_status(pipeline_id, stg_name, stg_seq, "Failed", self.error_data)
            raise ValueError(f"{self.error_data}")
        elif not run_id:
            self.error_data = self.exit_codes['UPSTREAM_RUNID_FETCH_FAILURE']
            run_id = self._insert_ppln_stg_status(pipeline_id, stg_name, stg_seq, "Failed", self.error_data)
            raise ValueError(f"{self.error_data}")
            
        # Initialize CrossReferenceModule with run_id to perform business enrichment
        
        try:
            # Execute enrichment logic: derive PlanCode, user enrollment crosswalkpath, and update lineage
            prior_class_output = self.crossref.process(run_id,pipeline_id,stg_name,stg_seq, s3_path, self.json_file_name )
           
            run_id = prior_class_output[0]
            if prior_class_output[1].get('USEENRLXWALK', '') in ('Y','y'):
                result = self.enl_src_prod.resolve(self.edi_data,prior_class_output,pipeline_id,stg_seq)
            if prior_class_output[1].get('USEENRLXWALK', '') in ('N','n'):
                result = self.dnu_resolve.resolve(self.edi_data,prior_class_output,pipeline_id,stg_seq)
        

        except Exception as e:
            # Log error for operational visibility and troubleshooting
            self.error_data = self.exit_codes['CROSSREFERENCE_PROCESS_FAILURE']
            run_id = self._insert_ppln_stg_status(pipeline_id,stg_name,stg_seq,"Failed",self.error_data)
            raise ValueError(f"Error in : {self.error_data}")
            
        # Append results of enrollment components pipeline 3 to the event payload for downstream pipeline stages
        event["ppln_03_enrollment_components"] = {
            "run_id": run_id,
            "ppln_id": pipeline_id,
            "stg_seq": stg_seq,
            "s3_path": s3_path
        }
            
        # Return enriched event object to next Lambda or pipeline stage
        return event

    def _insert_ppln_stg_status(self,pipeline_id,stg_name,stg_seq,status,error_data):
        now = datetime.now()
        status_data = self.pipeline_data.create_stage_execution(
            ppln_id=pipeline_id,
            date_id=now.strftime("%Y%m%d"),
            stg_name=stg_name,
            stg_seq=stg_seq,
            status=status,
            triggered_by="LambdaTrigger",
            retry_count=0,
            src_file_chunk_desc=f"{error_data}"
        )

        return status_data
        
def lambda_handler(event, context):
    return Handler().lambda_handler(event, context)

if __name__ == "__main__":
    event = {
    "timestamp": "2025-09-07T18:18:18.174783+00:00",
    "source": "sqs-lambda-trigger",
    "sqs_data": {
        "ppln_01_schema_verification": {
            "run_id": 11555,
            "ppln_id": 1,
            "stg_seq": 2,
            "s3_path": "s3://edge-834-parsed-json-s3-669773239353-us-east-1/json/NEM705AC1.json"
        },  
        "ppln_02_file_type_identification": {
            "file_type": "Historical",
            "run_id": 15072,
            "ppln_id": 2,
            "stg_seq": 1,
            "s3_path": "s3://edge-834-parsed-json-s3-669773239353-us-east-1/json/NEM705AC1.json"
        }
    }
}
    context = None
    handler = Handler()
    handler.lambda_handler(event, context)
    
    
    # Lambda Output result:
    # { 'ppln_01_schema_verification': {'run_id': 160, 'ppln_id': 1, 'stg_seq': 2, 's3_path': 's3://edge-834-parsed-json-s3-669773239353-us-east-1/json/NEM705AC1.json'}, 
    #   'ppln_02_file_type_identification': {'run_id': 217, 'ppln_id': 2, 'stg_seq': 1, 's3_path': 's3://edge-834-parsed-json-s3-669773239353-us-east-1/json/NEM705AC1.json'}, 
    #   'ppln_03_enrollment_components': {'run_id': 217, 'ppln_id': 3, 'stg_seq': 2, 's3_path': 's3://edge-834-parsed-json-s3-669773239353-us-east-1/json/NEM705AC1.json'}
    # }