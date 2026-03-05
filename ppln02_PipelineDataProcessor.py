import json
from typing import Dict, Any, Optional, Tuple, List
from datetime import datetime, timezone
from edge.building_blocks.db.pipeline_data_access import PipelineDataAccess
from edge.building_blocks.Logger import Logger

logger = Logger.get_logger(__name__)


class PipelineDataProcessor:
    def __init__(self, config):
        self.config = config
        self.data_access = PipelineDataAccess()

    def create_pipeline_stage_data(self, pipeline_id: str, stg_name: str, stg_seq: int):
        return {
            "ppln_id": pipeline_id,
            "stg_name": stg_name,
            "stg_seq": stg_seq,
            "status": "In Progress",
            "start_time": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            "date_id": datetime.now(timezone.utc).strftime("%Y%m%d")
        }

    def write_pipeline_stage_status(self, data):
        """Write pipeline stage status and return run_id"""
        result = self.data_access.create_stage_execution(**data)
        return result.get('run_id')

    def get_pipeline_stage_status(self, target_run_id):
        """Get pipeline stage status - returns a single dictionary"""
        result = self.data_access.get_stage_execution(target_run_id)

        return result
    
    def write_decision_params(self, step_run_id, pipeline_id, stg_seq, decsn_params_data, exit_code):
        """Write pipeline stage decision parameters"""
        decsn_params_data = {
            **exit_code,
            "data": [decsn_params_data]
        }
        self.data_access.create_decision_params(
            run_id=step_run_id,
            pipeline_id=pipeline_id,
            stg_seq=stg_seq,
            method_name='file_type_identification',
            params=decsn_params_data
        )

    def update_pipeline_stage_status(self, step_run_id, file_info, decsn_params_data):
        """Update pipeline stage status"""
        update_data = {
            "status": "Success",
            "src_file_name": file_info.get('src_file_name'),
            "src_file_path": file_info.get('src_file_path'),
            "src_file_chunk_name": file_info.get('src_file_chunk_name'),
            "src_file_chunk_path": file_info.get('src_file_chunk_path'),
            "end_time": datetime.now(timezone.utc)
        }

        if decsn_params_data:
            update_data["src_file_chunk_desc"] = json.dumps(decsn_params_data)

        self.data_access.update_stage_execution(step_run_id, **update_data)

    def extract_file_info(self, ppln_stg_data):
        """Extract file information from stage status dictionary"""
        try:
            if not ppln_stg_data:
                raise ValueError("No pipeline stage data provided")
            return {
                'src_file_name': ppln_stg_data.get('src_file_name'),
                'src_file_path': ppln_stg_data.get('src_file_path'),
                'src_file_chunk_name': ppln_stg_data.get('src_file_chunk_name'),
                'src_file_chunk_path': ppln_stg_data.get('src_file_chunk_path')
            }
        except Exception as e:
            logger.error(f"Error extracting file info: {str(e)}")
            return {
                'src_file_name': None,
                'src_file_path': None,
                'src_file_chunk_name': None,
                'src_file_chunk_path': None
            }

    def create_returning_data(self, sqs_data, step_run_id, pipeline_id, stg_seq):
        """Create data to return to next step in pipeline"""
        sqs_data[self.config["pipeline_02_file_type_identification"]] = {
            'run_id': step_run_id,
            'ppln_id': pipeline_id,
            'stg_seq': stg_seq,
            's3_path': sqs_data[self.config["pipeline_01_schema_validation"]]['s3_path']
        }
        return sqs_data