import json
from typing import Dict, Any
from datetime import datetime, timezone, date
from CrossRefValidations import CrossRefValidation
from edge.building_blocks.DataLineageOps import DataLineageOps
from edge.building_blocks.DataOperationsOps import DataOperationsOps
from edge.building_blocks.ConfigLoader import loadEnvironmentConfig
from edge.building_blocks.Logger import Logger
from edge.building_blocks.ExitCodesConstant import ExitCodesConstant
from edge.building_blocks.db.pipeline_data_access import PipelineDataAccess
from edge.building_blocks.ReaderWriter import S3ReaderWriter
from ContractResolver import IndependentSegments, SsnBasedContractResolution, ContractService

logger = Logger.get_logger(__name__)


class DateTimeEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, (datetime, date)):
            return obj.isoformat()
        if hasattr(obj, "_mapping"):  # Handle SQLAlchemy RowMapping objects
            return dict(obj)
        return super().default(obj)


class Handler:
    """
    Handler class for executing rule-based validation logic within a pipeline stage.
    """

    def __init__(self):
        self.config = loadEnvironmentConfig()
        self.data_lineage_ops = DataLineageOps()
        self.data_operations_ops = DataOperationsOps()
        self.crossRefVal = CrossRefValidation()
        self.exit_codes = ExitCodesConstant()
        self.S3ReaderWriter = S3ReaderWriter()
        self.ppln_data = PipelineDataAccess()
        self.conResIndSeg = IndependentSegments()
        self.conResSsn = SsnBasedContractResolution()
        self.ContractService = ContractService()

    @staticmethod
    def _convert_rowmapping_to_dict(data):
        """
        Convert SQLAlchemy RowMapping or nested structures to dict.
        Ensures nested lists/dicts are handled recursively and
        datetime/date/Decimal objects are converted to JSON-safe values.
        """
        # Handle lists/tuples
        if isinstance(data, (list, tuple)):
            return [Handler._convert_rowmapping_to_dict(item) for item in data]

        # Handle SQLAlchemy RowMapping
        if hasattr(data, "_mapping"):
            return {k: Handler._convert_rowmapping_to_dict(v) for k, v in data._mapping.items()}

        # Handle dicts
        if isinstance(data, dict):
            return {k: Handler._convert_rowmapping_to_dict(v) for k, v in data.items()}

        # Handle datetime/date
        if isinstance(data, (datetime, date)):
            return data.isoformat()

        # # Handle Decimal (common in SQLAlchemy results)
        # if isinstance(data, Decimal):
        #     return float(data)  # or str(data) if you prefer exact precision

        # Fallback: return as-is
        return data

    def lambda_handler(self, event: Dict[str, Any], context: Any) -> Dict[str, Any]:

        logger.info("Validation flow started")
        resultData = []
        method_metadata = {"class": "CrossRefValidation", "method": "handler"}
        src_file_chunk_desc_raw = []
        success_exit_code = self.exit_codes["VALIDATION_LAMBDA_SUCCESS"]
        fail_exit_code = self.exit_codes["VALIDATION_LAMBDA_FAILURE"]
        resolved_contract_id = None

        # Step 1: Extract run_id and s3_path
        ppln_02 = event.get("sqs_data", {}).get("ppln_02_file_type_identification", {})
        ppln_02_run_id = ppln_02.get("run_id")
        ppln_02_src_file_chunk_desc = self.crossRefVal._extractSrcFileChunkDesc(ppln_02_run_id)
        file_type = ppln_02_src_file_chunk_desc.get("file_type")

        ppln_03 = event.get("ppln_03_enrollment_components", {})
        prev_run_id = ppln_03.get("run_id")
        s3_path = ppln_03.get("s3_path")

        if not prev_run_id or not s3_path:
            logger.error("Missing required event parameters")
            raise ValueError("Missing run_id or s3_path in event")

        src_file_chunk_desc_raw = self.crossRefVal._extractSrcFileChunkDesc(prev_run_id)
        header = next((d for d in src_file_chunk_desc_raw if isinstance(d, dict) and "PlanCode" in d), {})

        planCode = header.get("PlanCode")

        # enrlxwlkhist = header.get("ENRLXWLKHIST")
        # enrlxwlkexch = header.get("ENRLXWLKEXCH")

        useEnrlXwalk = header.get("USEENRLXWALK")

        try:
            edi_data = self.S3ReaderWriter.readJson(s3_path)
            s3JsonData = edi_data.get("edi_data", {})
        except Exception:
            logger.error("Failed to fetch file from S3")
            raise

        # Step 2: Pipeline ID
        pipeline_id = self.config.get("ppln_03_enrollment_components")
        if not pipeline_id:
            logger.error("Pipeline configuration missing")
            raise ValueError("Missing ppln_03_enrollment_components in config")

        # Step 3: Stage info
        stages = self.ppln_data.get_pipeline_stages(pipeline_id)
        stage_data = next((s for s in stages if s["stg_nm"] == "Validation_Module"), None)
        if not stage_data:
            logger.error("Validation stage not found in pipeline definition")
            raise ValueError("Validation stage not found")

        stage_name = stage_data["stg_nm"]
        stage_sequence = stage_data["stg_seq"]

        # Step 3.1: Insert initial stage status
        curr_run_id = self.ppln_data.create_stage_execution(
            ppln_id=pipeline_id,
            stg_name=stage_name,
            stg_seq=stage_sequence,
            status="In Progress",
            start_time=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            date_id=datetime.now(timezone.utc).strftime("%Y%m%d"),
            src_file_name=s3_path.split("/")[-1],
            src_file_path=s3_path,
            src_file_chunk_name=s3_path.split("/")[-1],
            src_file_chunk_path=s3_path,
        )["run_id"]

        logger.info("Stage execution created")

        try:
            # Step 4: Validation rule IDs
            validations = self.data_operations_ops.pipelineValidationAssociation(
                select_columns=["rule_id"],
                filters={"ppln_id": pipeline_id, "stg_seq": stage_sequence},
            )
            rule_ids = [row["rule_id"] for row in validations]

            # Step 5: Full rule definitions
            rules = self.data_operations_ops.validationRule(
                select_columns=[
                    "rule_id", "clmn_nm", "validation_expression",
                    "rule_type", "error_code", "error_message", "rule_nm",
                ],
                filters={"rule_id": rule_ids},
            )

            # Step 6: Filter rules
            rule_data = [r for r in rules if r.get("rule_nm", "").strip() == "Enrollment Crosswalk Record Check"]

            # Step 7: Run validation
            if useEnrlXwalk in('Y', 'y') and (file_type == 'Historical' or file_type == 'Exchange-Regular'):

                logger.info("inside userenrlxalk path")
                resultData = self.crossRefVal.check_crosswalk_records(pipeline_id, prev_run_id, rule_data, s3_path, curr_run_id, stage_name, s3JsonData, src_file_chunk_desc_raw)

            elif useEnrlXwalk in ('N', '', ' ', None):

                logger.info("inside do not userenrlxalk path")

                if(file_type == 'Historical'):
                    logger.info("Deriving through not use xwalk for historical file")

                    resultData = self.crossRefVal.derive_emp_grp_level_without_xwalk(pipeline_id, rule_data, s3_path, curr_run_id, stage_name, s3JsonData, src_file_chunk_desc_raw)
                    logger.info("Derivation of emp_grp_lvl fields complete")

                    bus_lvl_5 = self.crossRefVal.derive_bl5_without_xwalk(s3JsonData, src_file_chunk_desc_raw)
                    logger.info("Derivation of bus_lvl_5 complete")
                    resultData = self._merge_derived_fields(resultData, bus_lvl_5)

                    benefit_package_id = self.crossRefVal.derive_benefit_package_without_xwalk(pipeline_id, s3_path, curr_run_id, stage_name, s3JsonData, src_file_chunk_desc_raw, resultData)
                    logger.info("Derivation of benefit_package_id complete")
                    resultData = self._merge_derived_fields(resultData, benefit_package_id)

                    b16_b17_result = self.crossRefVal.derive_b16_b17_without_xwalk(src_file_chunk_desc_raw, resultData, curr_run_id, pipeline_id, stage_name, s3_path)
                    logger.info("Derivation of BL6 and BL7 complete")
                    resultData = self._merge_derived_fields(resultData, b16_b17_result)

                elif(file_type == 'Exchange-Regular'):
                    logger.info("Deriving through not use xwalk for exchange file")

                    resultData = self.crossRefVal.derive_emp_grp_level_without_xwalk(pipeline_id, rule_data, s3_path, curr_run_id, stage_name, s3JsonData, src_file_chunk_desc_raw)
                    logger.info("Derivation of emp_grp_lvl fields complete")

                    resultData = self.crossRefVal.derive_b15_for_dnu_exchange(resultData, planCode)
                    logger.info("Derivation of bus lvl 5 complete")

                    if planCode == "780HO":
                        logger.info("Deriving BL6, BL7 without xwalk for planCode 780HO")
                        b16_b17_result = self.crossRefVal.derive_b16_b17_without_xwalk_780HO(src_file_chunk_desc_raw, resultData, planCode, curr_run_id, pipeline_id, stage_name, s3_path)
                        logger.info("Derivation of BL6 and BL7 with planCode 780HO complete")
                        resultData = self._merge_derived_fields(resultData, b16_b17_result)

                    elif planCode != "780HO":
                        logger.info("Deriving BL6, BL7 without xwalk for non-780HO planCode")
                        b16_b17_result = self.crossRefVal.derive_b16_b17_for_exchange_dnu_non780HO(src_file_chunk_desc_raw, resultData, planCode, curr_run_id, pipeline_id, stage_name, s3_path)
                        logger.info("Derivation of BL6 and BL7 without planCode 780HO complete")
                        resultData = self._merge_derived_fields(resultData, b16_b17_result)

            resolved_contract_id = self.ContractService._contract_service_resolution(src_file_chunk_desc_raw, s3JsonData, file_type)
            resultData = self._merge_derived_fields(resultData, resolved_contract_id)

            encoded_resultData = self._convert_rowmapping_to_dict(resultData)

            try:
                # Step 9: Update stage status to Success
                self.ppln_data.update_stage_execution(
                    curr_run_id,
                    status="Success",
                    end_time=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                    src_file_chunk_desc=json.dumps(encoded_resultData),
                )
                logger.info("Stage execution marked as Success")
            except Exception as e:
                logger.error("Failed to insert data in ppln_stg_decsn_param table")
                raise e


            try:
                # Step 10: Insert success decision parameters
                decsn_params = {**success_exit_code, "data": encoded_resultData}
                self.ppln_data.create_decision_params(
                    run_id=curr_run_id,
                    pipeline_id=pipeline_id,
                    stg_seq=stage_sequence,
                    params=decsn_params,
                    method_name=json.dumps(method_metadata),
                )
            except Exception as e:
                logger.error("Failed to insert success decision param")
                raise e

            return {
                "body": {"message": "Validation module executed successfully."},
                "status": "success",
                "statusCode": 200,
                "run_id": curr_run_id,
                "pipeline_id": pipeline_id,
                "stage_sequence": stage_sequence,
            }

        except Exception as e:
            # Step 11: Handle failure
            logger.error("Validation flow failed")
            encoded_resultData = self._convert_rowmapping_to_dict(resultData)
            self.ppln_data.update_stage_execution(
                curr_run_id,
                status="Failure",
                end_time=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                src_file_chunk_desc=json.dumps(encoded_resultData),
            )

            decsn_params = {**fail_exit_code, "data": encoded_resultData}
            try:
                self.ppln_data.create_decision_params(
                    run_id=curr_run_id,
                    pipeline_id=pipeline_id,
                    stg_seq=stage_sequence,
                    params=decsn_params,
                    method_name=json.dumps(method_metadata),
                )
            except Exception:
                logger.error("Failed to insert failure decision param")

            return {
                "statusCode": 500,
                "body": "Validation module failed"
                }
        
    def _merge_derived_fields(self, resultData, derived_list):
        """
        Merge derived fields (BL5, BL6, BL7, Status, ErrorCode, etc.)
        into the main resultData list based on MemberIdentifier.

        Rules:
        * Matches records by MemberIdentifier
        * Adds or overwrites simple fields
        * Accumulates ALL ErrorCodes exactly as they appear
        """

        if not derived_list:
            return resultData

        # Build lookup for fast access
        derived_map = {item.get("MemberIdentifier"): item for item in derived_list if isinstance(item, dict)}

        for rec in resultData:
            member_id = rec.get("MemberIdentifier")
            if not member_id or member_id not in derived_map:
                continue

            derived = derived_map[member_id]

            # --- Merge all simple fields except ErrorCode ---
            for key, value in derived.items():
                if key not in ("MemberIdentifier", "ErrorCode"):
                    rec[key] = value

            # --- Merge error codes (duplicates allowed) ---
            merged_errors = []

            # 1. Existing ErrorCodes list
            if "ErrorCodes" in rec and isinstance(rec["ErrorCodes"], list):
                merged_errors.extend(rec["ErrorCodes"])

            # 2. Existing single ErrorCode
            existing_error = rec.pop("ErrorCode", None)
            if existing_error:
                merged_errors.append(existing_error)

                # 3. Derived ErrorCode
            derived_error = derived.get("ErrorCode")
            if derived_error:
                merged_errors.append(derived_error)

            # 4. Only store if we have any
            if merged_errors:
                rec["ErrorCodes"] = merged_errors

        return resultData

def lambda_handler(event, context):
    """
    AWS Lambda entry point.
    """
    return Handler().lambda_handler(event, context)

if __name__ == "__main__":
    # Simulated input event for testing
    event = {
        "timestamp": "2025-09-07T18:18:18.174783+00:00",
        "source": "sqs-lambda-trigger",
        "sqs_data": {
            "ppln_01_schema_verification": {
                "run_id": 1,
                "ppln_id": 1,
                "stg_seq": 2,
                "s3_path": "s3://edge-834-parsed-json-s3-669773239353-us-east-1/json/20250910_111112.json"
            },
            "ppln_02_file_type_identification": {
                "run_id": 4706,
                "ppln_id": 2,
                "stg_seq": 1,
                "s3_path": "s3://edge-834-parsed-json-s3-669773239353-us-east-1/json/20250910_111112.json"
            },
            "ppln_03_enrollment_components": {
                # "run_id": 10870,      #usrenrlxwalk == enrlxwalkhist == n
                # "run_id": 10894,      #usrenrlxwalk == enrlxwalkhist == y
                "run_id": 4707,
                "ppln_id": 3,
                "stg_seq": 2,
                "s3_path": "s3://edge-834-parsed-json-s3-669773239353-us-east-1/json/NEM1178AC01.json" #DEV
                # "s3_path": "s3://edge-834-parsed-json-s3-005280032044-us-east-1/json/NEM1024AC01.json" #QA
            }
        }
    }

    # Extract the actual payload expected by lambda_handler
    # payload = event["ppln_03_enrollment_components"]

    # Initialize and invoke the handler
    handler = Handler()
    response = handler.lambda_handler(event, None)

    # Print the response for inspection
    import pprint
    pprint.pprint(response)