import json
import re
from datetime import datetime, timezone

from edge.building_blocks.DataLineageOps     import DataLineageOps
from edge.building_blocks.DataOperationsOps import DataOperationsOps
from edge.building_blocks.ConfigLoader import loadEnvironmentConfig
from edge.building_blocks.Logger import Logger
from edge.building_blocks.ExitCodesConstant import ExitCodesConstant
from edge.building_blocks.db.pipeline_data_access import PipelineDataAccess

logger = Logger.get_logger(__name__)

class CompletenessCheck:

    """
    Executes completeness validation on EDI data for a specific pipeline stage.

    This method performs the following steps:
    1. Inserts an initial 'In Progress' status for the pipeline stage.
    2. Retrieves mandatory validation rules associated with the stage.
    3. Applies each rule to the EDI data using a recursive index.
    4. Collects validation errors and inserts them into the decision parameter table.
    5. Updates the pipeline stage status to 'Validation Failed' or 'Success' based on results.
    6. Logs metadata and decision parameters for audit and lineage tracking.

    Args:
        edi_data (dict): Parsed EDI data structure to validate.
        pipeline_id (str): Identifier for the pipeline.
        stage_name (str): Name of the current stage.
        stage_sequence (int): Sequence number of the stage in the pipeline.
        s3_file_data (dict): Dictionary containing S3 paths and filenames for EDI and chunked files.
            Expected keys:
                - edi_file_name
                - edi_s3_path
                - edi_chunk_file_name
                - edi_chunk_s3_path
                - json_s3_path

    Raises:
        ValueError: If validation errors are found.
        RuntimeError: If required data cannot be fetched or inserted.
        Exception: For any unexpected failures during processing.
    """

    def __init__(self):
        # Initialize dependencies
        self.pipeline_data = PipelineDataAccess()
        # self.data_operations_ops = DataOperationsOps()
        self.config = loadEnvironmentConfig()
        self.exit_codes = ExitCodesConstant()

    def completeness_check(self, edi_data, pipeline_id, stage_name, stage_sequence, s3_file_data):
        logger.info("Starting EDI validation")

        # Metadata for tracking the method origin
        method_metadata = {
            "class": "CompletenessCheck",
            "method": "completeness_check"
        }

        # Exit codes from config
        success_exit_code = self.exit_codes["COMPLETENESS_CHECK_SUCCESS"]
        fail_exit_code = self.exit_codes["COMPLETENESS_CHECK_FAILURE"]

        validation_handled = False
        try:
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
            
            run_id = stage_result['run_id']

            if not run_id:
                raise RuntimeError("Stage status insertion failed - no run_id returned")

            logger.info(f"Stage run_id: {run_id}")

            # Step 2: Fetch validation rule associations
            filters = {
                "is_mandatory": 'Y'
            }
            rules = self.pipeline_data.get_validation_rules_for_stage(
                pipeline_id=pipeline_id,
                stage_seq=stage_sequence,
                filters=filters
            )

            if not rules:
                raise RuntimeError("Validation rules query returned empty")

            # validation_dict = {rule["rule_id"]: rule for rule in rules}

            # Step 4: Apply validation rules
            validation_errors = []
            source_file_chunk_desc = {}

            # Calls the helper function defined outside the class
            full_index, reverse_index = build_edi_index(edi_data)

            for rule in rules:
                rule_id = rule.get("rule_id")
                column = rule.get("clmn_nm")
                condition = rule.get("validation_expression", "").strip()
                rule_type = rule.get("rule_type", "").strip().upper()
                is_param_flag = rule.get("is_param", "").strip().upper()
                error_code = rule.get("error_code")
                error_message = rule.get("error_message")

                # Apply rule using reverse index
                if self._apply_rule(rule_type, column, condition, reverse_index):
                    validation_errors.append({
                        "rule_id": rule_id,
                        "error_code": error_code,
                        "error_message": error_message
                    })

                # Collect metadata using reverse index
                try:
                    if is_param_flag == "Y" and column in reverse_index and reverse_index[column]:
                        # Assuming we want the value from the first occurrence if multiple exist
                        source_file_chunk_desc[column] = reverse_index[column][0]["value"]
                        logger.info(f"Collected param {column}")
                except Exception as e:
                    logger.error(f"Failed to collect param {column}: {e}")
                    raise e

            # Step 5: Handle validation failure
            if validation_errors:
                validation_handled = True
                self.pipeline_data.update_stage_execution(
                    run_id,
                    status="Failure",
                    src_file_chunk_desc=json.dumps(self.exit_codes["COMPLETENESS_CHECK_FAILURE"]),
                    end_time=datetime.now(timezone.utc)
                )

                decision_param_data = {
                    **fail_exit_code,
                    "data": validation_errors
                }

                # Insert validation errors into decision param table
                self.pipeline_data.create_decision_params(
                    run_id=run_id,
                    pipeline_id=pipeline_id,
                    stg_seq=stage_sequence,
                    method_name=json.dumps(method_metadata),
                    params=decision_param_data
                )

                failure_reasons = [e["error_message"] for e in validation_errors]
                raise ValueError("Validation failed: " + "; ".join(failure_reasons))

            # Step 6: Handle success path
            source_file_chunk_desc["s3_path"] = s3_file_data["json_s3_path"]
            source_file_chunk_desc_json = json.dumps(source_file_chunk_desc)

            try:
                self.pipeline_data.update_stage_execution(
                    run_id,
                    status="Success",
                    src_file_chunk_desc=source_file_chunk_desc_json,
                    end_time=datetime.now(timezone.utc)
                )
            except Exception as e:
                logger.error(f"Failed to update stage status for success: {e}")
                raise e

            decision_param_data = {
                **success_exit_code,
                "data": []
            }

            # Insert success decision param
            self.pipeline_data.create_decision_params(
                run_id=run_id,
                pipeline_id=pipeline_id,
                stg_seq=stage_sequence,
                method_name=json.dumps(method_metadata),
                params=decision_param_data
            )

            # Step 7: Build schema verification metadata for downstream use
            logger.info("EDI validation completed successfully")

            # Final return payload for downstream processing
            return {
                "ppln_01_schema_verification_data": {
                    "ppln_01_schema_verification": {
                        "run_id": run_id,
                        "ppln_id": pipeline_id,
                        "stg_seq": stage_sequence,
                        "s3_path": s3_file_data["json_s3_path"]
                    }
                },
                "s3_file_data": s3_file_data
            }

        except Exception as e:
            # Step 8: Handle unexpected exceptions (not validation failures)
            if validation_handled:
                # Validation failure already handled - skip duplicate inserts
                raise e

            logger.error(f"Completeness check failed unexpectedly: {e}")

            # Build fallback decision param for unexpected failure
            self.pipeline_data.update_stage_execution(
                run_id,
                status="Failure",
                src_file_chunk_desc=json.dumps(self.exit_codes["COMPLETENESS_CHECK_FAILURE"]),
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
            raise e

    def _apply_rule(self, rule_type, column, condition, reverse_index):
        """
        Applies a validation rule using reverse index for fast lookup.
        """
        entries = reverse_index.get(column, [])

        if rule_type == "SYNTAX":
            if condition == "IS_PRESENT":
                if not entries:
                    logger.warning(f"{column} is missing")
                    return True

            elif condition == "NOT_NULL":
                for entry in entries:
                    path = entry.get("full_path")
                    value = entry.get("value")
                    if value in [None, ""]:
                        logger.warning(f"{column} is null or empty at {path}")
                        return True
            
            else: # Assume regex
                for entry in entries:
                    path = entry.get("full_path")
                    value = entry.get("value")
                    try:
                        if value is None or not re.match(condition, str(value)):
                            logger.warning(f"{column} at {path} does not match pattern: {condition}")
                            return True
                    except re.error:
                        logger.error(f"Invalid regex pattern: {condition}")
                        return True

        elif rule_type == "SEMANTIC":
            logger.info(f"SEMANTIC rule for {column} with values: {condition}")
            # Add logic here

        elif rule_type == "CUSTOM":
            logger.info(f"CUSTOM rule for {column} with logic: {condition}")
            # Add logic here

        elif rule_type == "CROSSFIELD":
            logger.info(f"CROSSFIELD rule for {column} with logic: {condition}")
            # Add logic here
        
        return False

# ------------------------------------------------------------------------------
# Helper Function (Defined outside the class)
# ------------------------------------------------------------------------------

def build_edi_index(data, parent_key="", sep="."):
    """
    Builds both full index and reverse index from nested EDI data.

    Returns:
        full_index: dict mapping full paths to values
        reverse_index: dict mapping field names to (full_path, value) tuples
    """
    full_index = {}
    reverse_index = {}

    def traverse(obj, current_path):
        if isinstance(obj, dict):
            for k, v in obj.items():
                full_path = f"{current_path}{sep}{k}" if current_path else k
                
                full_index.setdefault(full_path, []).append(v)
                reverse_index.setdefault(k, []).append({
                    "full_path": full_path,
                    "value": v
                })

                traverse(v, full_path)
        
        elif isinstance(obj, list):
            for i, item in enumerate(obj):
                full_path = f"{current_path}[{i}]"
                traverse(item, full_path)

    traverse(data, parent_key)
    return full_index, reverse_index