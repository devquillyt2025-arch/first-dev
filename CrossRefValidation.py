import json
from datetime import datetime
from sqlalchemy import text
from edge.building_blocks.DataLineageOps import DataLineageOps
from edge.building_blocks.DataOperationsOps import DataOperationsOps
from edge.building_blocks.ConfigLoader import loadEnvironmentConfig
from edge.building_blocks.ReaderWriter import AuroraDBReaderWriter
from edge.building_blocks.ReaderWriter import S3ReaderWriter
from edge.building_blocks.Logger import Logger
from edge.building_blocks.db.pipeline_data_access import PipelineDataAccess
from edge.building_blocks.db.session_manager import DBSessionManager
from typing import List, Dict, Any, Optional
from datetime import date

logger = Logger.get_logger(__name__)

class CrossRefValidation:
    """
    Performs cross-reference validations for enrollment data against reference tables.
    Includes logic for checking enrollment crosswalk records and logging rejections.
    """

    def __init__(self):
        # Initialize dependencies and configuration
        self.aurora_db = AuroraDBReaderWriter()
        self.data_lineage_ops = DataLineageOps()
        self.data_operations_ops = DataOperationsOps()
        self.S3ReaderWriter = S3ReaderWriter()
        self.config = loadEnvironmentConfig()
        self.ppln_data = PipelineDataAccess()
        self.sql_alchmey_session = DBSessionManager()


    def check_crosswalk_records(self, pipeline_id, prev_run_id, rule_data, s3_path, curr_run_id, stage_name, s3JsonData, src_file_chunk_desc_raw):
        """
        Employer Group derivation process:
        - Extracts header and member data
        - Validates crosswalk data and effective dates
        - Falls back to EDI data if needed
        - Punches rejection errors when rules fail
        - Returns results list with accepted/rejected members
        """
        try:
            logger.info("Starting Employer Group derivation process")
            results = []
            rejection_payloads = []
            failed_count = 0

            # --- Extract header and member data ---
            # src_file_chunk_desc_raw = self._extractSrcFileChunkDesc(prev_run_id)
            header = next((d for d in src_file_chunk_desc_raw if isinstance(d, dict) and "PlanCode" in d), {})
            members = [d for d in src_file_chunk_desc_raw if isinstance(d, dict) and "MemberIdentifier" in d]

            bus_level_4_id = header.get("PlanCode")
            enrlxwlkhist = header.get("ENRLXWLKHIST")

            # --- Process each member ---
            for member in members:
                source_id = member.get("Source_id")
                product_id = member.get("Product_ID")
                premium_subsidy_fg = member.get("SubsidyIndicator")
                as_of_date_str = member.get("As_of_Date")
                member_identifier = member.get("MemberIdentifier")
                member_type = self._getMemberType(s3JsonData, member_identifier)

                if not all([bus_level_4_id, source_id, product_id, premium_subsidy_fg, as_of_date_str]):
                    logger.info("Missing data for member, skipping.")
                    failed_count += 1
                    error_pairs = self._build_error(member_type, "missing_crosswalk", enrlxwlkhist)
                    self._reject_member(results, rejection_payloads, member_identifier, error_pairs)
                    continue

                try:
                    as_of_date_obj = datetime.strptime(as_of_date_str, "%Y%m%d").date()
                except Exception as e:
                    logger.error(f"Invalid date for member {member_identifier}: {e}")
                    continue

                # Set instance variables for crosswalk query
                self.bus_level_4_id = bus_level_4_id
                self.enrlxwlkhist = enrlxwlkhist
                self.source_id = source_id
                self.product_id = product_id
                self.premium_subsidy_fg = premium_subsidy_fg

                x_walk_data = self._get_crosswalk_data()
                if x_walk_data is None:
                    failed_count += 1
                    error_pairs = self._build_error(member_type, "missing_crosswalk", enrlxwlkhist)
                    self._reject_member(results, rejection_payloads, member_identifier, error_pairs)
                    continue

                # --- Bus/Benefit package keys check ---
                required_keys = ["bus_level_4_id", "bus_level_5_id", "bus_level_6_id",
                                 "bus_level_7_id", "rate_package_code", "benefit_package_id"]
                if x_walk_data is None or not all(k in x_walk_data and x_walk_data[k] for k in required_keys):
                    failed_count += 1
                    error_pairs = self._build_error(member_type, "missing_crosswalk", enrlxwlkhist)
                    if error_pairs:
                        self._reject_member(results, rejection_payloads, member_identifier, error_pairs)
                        continue

                # --- Group/Division IDs ---
                empgrp_level_1_id = empgrp_level_2_id = None
                required_keys = ["empgrp_level_1_id", "empgrp_level_2_id"]

                if x_walk_data is not None and all(k in x_walk_data and x_walk_data[k] for k in required_keys):
                    empgrp_level_1_id = (x_walk_data.get("empgrp_level_1_id") or "").strip()
                    empgrp_level_2_id = (x_walk_data.get("empgrp_level_2_id") or "").strip()

                if x_walk_data is not None and not empgrp_level_1_id and not empgrp_level_2_id:
                    logger.info("Falling back to EDI data for group/division IDs")
                    fallback_ids = self._extract_group_and_division_ids_from_edi(s3JsonData, member_identifier)
                    empgrp_level_1_id = fallback_ids.get("group_id")
                    empgrp_level_2_id = fallback_ids.get("division_id")

                    if empgrp_level_1_id and not x_walk_data.get("empgrp_level_1_id"):
                        x_walk_data["empgrp_level_1_id"] = empgrp_level_1_id
                    else:
                        logger.info("Successfully EmpGrpLevel_1_ID derived from Enrollment cross walk table.")

                    if empgrp_level_2_id and not x_walk_data.get("empgrp_level_2_id"):
                        x_walk_data["empgrp_level_2_id"] = empgrp_level_2_id
                    else:
                        logger.info("Successfully EmpGrpLevel_2_ID derived from Enrollment cross walk table.")

                # --- Effective date check ---
                if x_walk_data and empgrp_level_1_id and empgrp_level_2_id:
                    if not (as_of_date_obj and x_walk_data["effective_date"] <= as_of_date_obj <= x_walk_data["end_date"]):
                        failed_count += 1
                        error_pairs = self._build_error(member_type, "missing_crosswalk", enrlxwlkhist)
                        if error_pairs:
                            self._reject_member(results, rejection_payloads, member_identifier, error_pairs)
                            continue

                # --- Group/Division missing checks ---
                if not empgrp_level_1_id:
                    failed_count += 1
                    error_pairs = self._build_error(member_type, "missing_group", enrlxwlkhist)
                    self._reject_member(results, rejection_payloads, member_identifier, error_pairs)
                    continue

                if not empgrp_level_2_id:
                    failed_count += 1
                    error_pairs = self._build_error(member_type, "missing_division", enrlxwlkhist)
                    self._reject_member(results, rejection_payloads, member_identifier, error_pairs)
                    continue


                # --- Accepted member ---
                results.append({
                    "MemberIdentifier": member_identifier,
                    "Status": "Accepted",
                    "XwalkData": x_walk_data,
                })

            # --- Log rejections ---
            if rejection_payloads:
                self._create_rejection_logs(
                    rule_data=rule_data,
                    member_identifier=None,
                    current_run_id=curr_run_id,
                    pipeline_id=pipeline_id,
                    stage_name=stage_name,
                    s3_path=s3_path,
                    rejected_data=rejection_payloads,
                    source_record=members
                )

            logger.info(f"Total failed responses: {failed_count}")
            return results

        except Exception as e:
            logger.error(f"Error in x_walk_data: {str(e)}")
            raise e

    def _create_rejection_logs(self, rule_data, member_identifier, current_run_id,
                               pipeline_id, stage_name, s3_path, source_record,
                               rejected_data=None):
        """
        Creates rejection logs for failed validations and writes them to the database.
        """
        rejection_log_data = {
            "run_id": str(current_run_id),
            "pipeline_id": pipeline_id,
            "stage_name": stage_name,
            "source_system": s3_path,
            "source_file_name": s3_path.split('/')[-1]
        }

        rejection_log_id = self.data_operations_ops.writeRejectionLog(data=rejection_log_data)
        rejection_reason = {}

        if rule_data:
            rule = rule_data[0]

            rejection_reason = {
                "RulesRejection": {
                    "RuleID": rule.get("rule_id"),
                    "ColumnName": rule.get("clmn_nm"),
                    "ValidationExpression": rule.get("validation_expression"),
                    "RuleType": rule.get("rule_type"),
                    "ErrorCode": rule.get("error_code"),
                    "ErrorMessage": rule.get("error_message"),
                    "RuleName": rule.get("rule_nm")
                }
            }

        if rejected_data:
            rejection_reason["RejectionData"] = rejected_data

        ib_834_rej_data = {
            "rejection_log_id": rejection_log_id["rejection_id"],
            "source_file_chunck_name": s3_path.split('/')[-1],
            "columns_rejection_reason": json.dumps(rejection_reason),
            "source_record": json.dumps(source_record)
        }

        self.data_operations_ops.writeIB834Rejection(data=ib_834_rej_data)
        return rejection_log_id

    def _get_crosswalk_data(self):
        """
        Queries the enrollment_crosswalk reference table using instance variables
        and returns the first matching record as a dictionary.
        """
        query = f"""
            SELECT bus_level_4_id, bus_level_5_id, bus_level_6_id, bus_level_7_id,
                rate_package_code, benefit_package_id, effective_date, end_date,
                empgrp_level_1_id, empgrp_level_2_id
            FROM reference.enrollment_crosswalk
            WHERE TRIM(bus_level_4_id) = '{self.bus_level_4_id}'
              AND TRIM(source_id) = '{self.source_id}'
              AND TRIM(product_id) = '{self.product_id}'
              AND TRIM(premium_subsidy_fg) = '{self.premium_subsidy_fg}'
              AND TRIM(void_flag) = 'N'
              AND TRIM(audit_flag) = 'N';
        """
        with self.sql_alchmey_session.session() as session:
            cross_walk_data = [dict(row) for row in session.execute(text(query)).mappings()]

        if not cross_walk_data:
            logger.info("No matching crosswalk record found.")
            return None
        else:
            logger.info("Successfully BL04, BL05, BL06, BL07, Benefit Package, Rate Package, Effective Date and End Date derived from Enrollment cross walk table.")

        return cross_walk_data[0]

    def _extract_group_and_division_ids_from_edi(self, parsed_json, member_id):
        """
        Extracts group ID, division ID, and member type from EDI fallback data.

        Args:
            parsed_json (dict): Parsed EDI JSON structure.
            member_id (str): Member identifier to match.

        Returns:
            Dict[str, Optional[str]]: Dictionary with group_id, division_id, and member_type.
        """
        result = {
            "group_id": None,
            "division_id": None,
        }

        try:
            transactions = parsed_json.get("Interchange", {}).get("Transactions", [])
            for txn in transactions:
                member_segments = txn.get("MemberLevelDetailSegments", [])
                for member in member_segments:
                    if member.get("2100ASegmentNM1MemberName", {}).get("MemberIdentifierSSN") != member_id:
                        continue

                    # Group ID (1L)
                    policy_ref = member.get("2000SegmentREFMemberPolicyNumber", {})
                    if policy_ref.get("MemberPolicyReferenceIDQualifier") == "1L":
                        result["group_id"] = policy_ref.get("MemberPolicyReferenceIdentification")

                    # Division ID (DX)
                    supplemental_ref = member.get("2000SegmentREFMemberSupplemental", {})
                    if supplemental_ref.get("MemberSupplementalReferenceIDQualifier1") == "DX":
                        result["division_id"] = supplemental_ref.get("MemberSupplementalReferenceIdentification1")

                    # If both found, stop early efficient
                    if result["group_id"] and result["division_id"]:
                        return result

        except Exception as e:
            logger.error(f"Error extracting EDI fallback for member: {e}")

        return result

    def _extractSrcFileChunkDesc(self, run_id):
        """
        Extracts the source file chunk description from the pipeline data access.

        Args:
            run_id (str): The run ID to fetch data for the pipeline stage.

        Returns:
            str: The source file chunk description.
        """
        ppln_stg_data = self.ppln_data.get_stage_execution(run_id)
        src_file_chunk_desc_raw = ''
        logger.info("Pipeline stage data retrieved")

        # for record in ppln_stg_data.get("src_file_chunk_desc"):
        chunk_desc_raw = ppln_stg_data.get("src_file_chunk_desc")
        if not chunk_desc_raw:
            logger.error("there is no src_file_chunk_desc")

        try:
            src_file_chunk_desc_raw = json.loads(chunk_desc_raw)
        except Exception as e:
            logger.error("Failed to parse JSON: %s", e)

        return src_file_chunk_desc_raw

    def _getMemberType(self, parsed_json, member_id):
        """
        Extracts member type from EDI fallback data.

        Args:
            parsed_json (dict): Parsed EDI JSON structure.
            member_id (str): Member identifier to match.

        Returns:
            str: Member type ("Subscriber" or "Dependent").
        """
        member_type = None

        try:
            transactions = parsed_json.get("Interchange", {}).get("Transactions", [])
            for txn in transactions:
                member_segements = txn.get("MemberLevelDetailSegments", [])
                for member in member_segements:
                    if member.get("2100ASegmentNM1MemberName", {}).get("MemberIdentifierSSN") != member_id:
                        continue

                    # break  # Stop after finding the matching member
                    ins_segment = member.get("2000SegmentINSMemberDetail", {})
                    relationship_code = ins_segment.get("MemberDetailIndividualRelationshipCode")

                    # Determine member type
                    if relationship_code == "18":
                        member_type = "Subscriber"
                    elif relationship_code:
                        member_type = "Dependent"

                    if member_type:
                        return member_type

        except Exception as e:
            logger.error(f"Error extracting EDI fallback for member: {e}")

        return member_type

    def _build_error(self, member_type, scenario, enrlxwlkhist=None):
        """
        Return error_pairs dict based on scenario and member_type.
        Scenarios: 'missing_crosswalk', 'missing_group', 'missing_division'
        """
        errors = {
            "missing_crosswalk_N": {
                "Subscriber": {"error_code": "MEHPI01504", "error_message": "Crosswalk entry not found for Subscriber"},
                "Dependent": {"error_code": "MEHPI01507", "error_message": "Crosswalk entry not found for Dependent"}
            },
            "missing_crosswalk_Y": {
                "Subscriber": {"error_code": "MEHPI01519", "error_message": "External Group/Division not found on Enrollment Xwalk for Subscriber"},
                "Dependent": {"error_code": "MEHPI01520", "error_message": "External Group/Division not found on Enrollment Xwalk for Dependent"}
            },
            "missing_group": {
                "Subscriber": {"error_code": "MEHPI01503", "error_message": "Group/Division not found on IB 834 txn or on Enrollment Crosswalk for Subscriber"},
                "Dependent": {"error_code": "MEHPI01506", "error_message": "Group/Division not found on IB 834 txn or on Enrollment Crosswalk for Dependent"}
            },
            "missing_division": {
                "Subscriber": {"error_code": "MEHPI01502", "error_message": "Division not found on IB 834 txn or on Enrollment Crosswalk for a Contract"},
                "Dependent": {"error_code": "MEHPI01505", "error_message": "Division not found on IB 834 txn or on Enrollment Crosswalk for a Dependent"}
            },
            "missing_b17":{
                "error_code": "ME0N607501"
            },
            "missing_benefit_xref":{
                "error_code": "NAAEE06558"
            },
            "benefit_missing": {
                "error_code": "ME01316503"
            },
            "benefit_not_numeric": {
                "error_code": "NAAEE06553"
            },
            "benefit_out_of_range": {
                "error_code": "NAAEE06552"
            }
        }
        key = f"{scenario}_{enrlxwlkhist}" if scenario == "missing_crosswalk" else scenario
        scenario_errors = errors.get(key, {})

        # If this scenario has member_type_specific errors
        if isinstance(scenario_errors, dict) and member_type in scenario_errors:
            return scenario_errors.get(member_type, {})
        # Otherwise return the scenario-level error
        return scenario_errors

    def _reject_member(self, results, rejection_payloads, member_identifier, error_pairs):
        """
        Append rejection payload to results and rejection list.
        """
        payload = {
            "MemberIdentifier": member_identifier,
            "Status": "Rejected",
            "ErrorCode": error_pairs.get("error_code"),
            # "ErrorMessage": error_pairs.get("error_message")
        }
        rejection_payloads.append(payload)
        results.append(payload)


    # derive groupd_id and division id without crosswalk
    def derive_emp_grp_level_without_xwalk(self, pipeline_id, rule_data, s3_path, curr_run_id, stage_name, s3JsonData, src_file_chunk_desc_raw):

        logger.info("Starting Employer Group derivation process without crosswalk")
        try:
            # --- Extract header and member data ---
            # src_file_chunk_desc_raw = self._extractSrcFileChunkDesc(prev_run_id)
            members = [d for d in src_file_chunk_desc_raw if isinstance(d, dict) and "MemberIdentifier" in d]

            rejection_payloads = []
            results = [] # collect per-member results
            failed_count = 0

            # --- Process each member ---
            for member in members:
                resultSet = {}
                member_identifier = member.get("MemberIdentifier")
                member_type = self._getMemberType(s3JsonData, member_identifier)

                fallback_ids = self._extract_group_and_division_ids_from_edi(s3JsonData, member_identifier)
                group_id = fallback_ids.get("group_id")
                division_id = fallback_ids.get("division_id")

                if not group_id:
                    failed_count += 1
                    error_pairs = self._build_error(member_type, "missing_group")
                    self._reject_member(results, rejection_payloads, member_identifier, error_pairs)
                    continue

                # --- group_id present -> ACCEPT ---
                resultSet = {
                    "MemberIdentifier": member_identifier,
                    "Status": "Accepted",
                    "group_id": group_id
                }

                # --- division_id missing -> include error in same result ---
                if not division_id:
                    failed_count += 1
                    error_pairs = self._build_error(member_type, "missing_division")
                    resultSet["ErrorCode"] = error_pairs.get("error_code")
                    self._reject_member([], rejection_payloads, member_identifier, error_pairs)
                else:
                    resultSet["division_id"] = division_id

                results.append(resultSet)

            # --- Log rejections ---
            if rejection_payloads:
                self._create_rejection_logs(
                    rule_data=rule_data,
                    member_identifier=None,
                    current_run_id=curr_run_id,
                    pipeline_id=pipeline_id,
                    stage_name=stage_name,
                    s3_path=s3_path,
                    rejected_data=rejection_payloads,
                    source_record=members,
                )
            
            logger.info(f"Total failed responses: {failed_count}")
            return results
        
        except Exception as e:
            logger.error(f"Error in derive_emp_grp_level_without_xwalk: {str(e)}")
            raise
        
    def derive_bl5_without_xwalk(self, s3JsonData, src_file_chunk_desc_raw):
        logger.info("Starting BL5 derivation process without crosswalk")
        results = []

        try:
            header = next((d for d in src_file_chunk_desc_raw if isinstance(d, dict) and "PlanCode" in d), {})
            members = [d for d in src_file_chunk_desc_raw if isinstance(d, dict) and "MemberIdentifier" in d]

            bus_level_4_id = header.get("PlanCode")

            for member in members:
                member_identifier = member.get("MemberIdentifier")

                ref02_bus_lvl_5 = self._extract_bl5_from_edi(s3JsonData, member_identifier)

                if not ref02_bus_lvl_5 or ref02_bus_lvl_5.strip() == "":
                    bus_lvl_5 = bus_level_4_id
                else:
                    bus_lvl_5 = self._call_pg_ref_code_cat_table(ref02_bus_lvl_5)
                    if not bus_lvl_5 or str(bus_lvl_5).strip() == "":
                        bus_lvl_5 = bus_level_4_id

                logger.info("Successfully BL05 derived from Enrollment cross walk table.")

                results.append({
                    "MemberIdentifier": member_identifier,
                    "BL5": bus_lvl_5
                })

            logger.info("BL5 derivation successful")
            return results

        except Exception as e:
            logger.error("Failed to derive bl5 without xwalk")
            raise e


    def _extract_bl5_from_edi(self, parsed_json, member_id):
        try:
            transactions = parsed_json.get("Interchange", {}).get("Transactions", [])
            for txn in transactions:
                member_segements = txn.get("MemberLevelDetailSegments", [])
                for member in member_segements:
                    if member.get("2100ASegmentNM1MemberName", {}).get("MemberIdentifierSSN") != member_id:
                        continue

                    # Extract health coverage REF
                    ref_segment = member.get("2300SegmentREFHealthCoveragePolicyNumber", {})
                    for i in range(1, 15):
                        qualifier_key = f"MemberHealthCoverageREFQualifier{i}"
                        identifier_key = f"MemberHealthCoverageREFIdentification{i}"

                        if ref_segment.get(qualifier_key) == "XX2":
                            return ref_segment.get(identifier_key)

            return None

        except Exception as e:
            logger.error(f"Error extracting EDI fallback for member: {e}")
            return None


    def _call_pg_ref_code_cat_table(self, ref02_bus_lvl_5):
        query = text("""
            SELECT code_value_id
            FROM reference.code_translation
            WHERE TRIM(code_catg_id) = 'PG'
            AND TRIM(external_code_set) = 'NASCO'
            AND TRIM(external_cd_value) = :ref02
            AND TRIM(convert_direction) = 'I';
        """)

        with self.sql_alchmey_session.session() as session:
            row = session.execute(query, {"ref02": ref02_bus_lvl_5}).mappings().first()

        if not row:
            logger.info("No matching bus_lvl_5 record found.")
            return None

        return row["code_value_id"]


    def derive_bl5_for_dnu_exchange(self, resultData, planCode):

        if not planCode or not str(planCode).strip():
            logger.error("BL4 plan code missing")
            return resultData

        for rec in resultData:
            rec["BL5"] = planCode
        logger.info("BL5 populated successfully.")
        return resultData

    def derive_bl6_bl7_without_xwalk_780H0(self, src_file_chunk_desc_raw: List[Dict[str, Any]], resultData: List[Dict[str, Any]], planCode: str, curr_run_id: str, pipeline_id: str, stage_name: str, s3_path: str):
        """
        Derive BL6 and BL7 values for members without using a crosswalk.

        Args:
            src_file_chunk_desc_raw: Raw chunk of source file data containing member dictionaries.
            resultData: Current result data list to match members against.
            planCode: The plan code string (e.g. "780H0").

        Returns:
            A list of dictionaries containing MemberIdentifier and derived BL6/BL7 values,
            or rejection payloads if BL7 is missing.
        """
        logger.info("Exchange : Starting BL6 and BL7 derivation process without crosswalk")
        results = []
        rejection_payloads = []
        failed_count = 0

        try:
            # Filter only dicts with MemberIdentifier
            members = [d for d in src_file_chunk_desc_raw if isinstance(d, dict) and "MemberIdentifier" in d]

            # Before iterating resultData
            if resultData is None:
                logger.error("resultData is None - skipping BL6/BL7 derivation")
                resultData = []

            for member in members:
                member_identifier = member.get("MemberIdentifier")

                as_of_date_str = member.get("As_of_Date")
                if as_of_date_str:
                    try:
                        as_of_date = datetime.strptime(as_of_date_str, "%Y%m%d").date()
                    except ValueError:
                        logger.error(f"Invalid date format for member {member_identifier}")
                        as_of_date = None
                else:
                    as_of_date = None

                # Match against resultData for group/division IDs
                matching_result = next(
                    (rd for rd in resultData if rd.get("MemberIdentifier") == member_identifier),
                    {}
                )

                grp_id = matching_result.get("group_id") or None
                div_id = matching_result.get("division_id") or None
                bus_lvl_5 = matching_result.get("BL5") or None

                # Call helper to fetch BL6/BL7
                resultRows = self._call_emp_grp_bus_lvl_ntwrk_assn_table(grp_id, div_id, planCode, bus_lvl_5, as_of_date)
                logger.info("derived BL6 and BL7 from EmpGrpBusLvlNtwrkAssn table without crosswalk")

                # Reject if no rows returned
                if not resultRows:
                    logger.error("BL7 not found for member")
                    failed_count += 1
                    error_pairs = self._build_error(None, "missing_bl7")
                    self._reject_member(results, rejection_payloads, member_identifier, error_pairs)
                    continue

                resultRow = resultRows[0]

                # Reject if BL7 missing
                if resultRow.get("bus_level_7_id") is None:
                    logger.error("BL7 not found for member")
                    failed_count += 1
                    error_pairs = self._build_error(None, "missing_bl7")
                    self._reject_member(results, rejection_payloads, member_identifier, error_pairs)
                    continue

                bl6_value = resultRow.get("bus_level_6_id") or ""

                results.append({
                    "MemberIdentifier": member_identifier,
                    "BL6": bl6_value,
                    "BL7": resultRow.get("bus_level_7_id")
                })

            # --- Log rejections ---
            if rejection_payloads:
                self._create_rejection_logs(
                    rule_data=None,
                    member_identifier=None,
                    current_run_id=curr_run_id,
                    pipeline_id=pipeline_id,
                    stage_name=stage_name,
                    s3_path=s3_path,
                    rejected_data=rejection_payloads,
                    source_record=members,
                )

            logger.info("BL6 and BL7 derivation successful")
            return results

        except Exception as e:
            logger.error("Failed to derive bl6 and bl7 without xwalk")
            raise e

    def derive_bl6_bl7_for_exchange_dnu_non780HO(self, src_file_chunk_desc_raw: List[Dict[str, Any]], resultData: List[Dict[str, Any]], planCode: str, curr_run_id: str, pipeline_id: str, stage_name: str, s3_path: str):
        logger.info("Exchange : Starting BL6 derivation process without crosswalk for Non-780HO")
        results = []
        rejection_payloads = []
        failed_count = 0

        try:
            # Filter only dicts with MemberIdentifier
            members = [d for d in src_file_chunk_desc_raw if isinstance(d, dict) and "MemberIdentifier" in d]

            # Before iterating resultData
            if resultData is None:
                logger.error("resultData is None - skipping BL6/BL7 derivation")
                resultData = []

            for member in members:
                member_identifier = member.get("MemberIdentifier")
                as_of_date_str = member.get("As_of_Date")
                benefit_package_id = member.get("Benefit_Package_ID")

                if as_of_date_str:
                    try:
                        as_of_date = datetime.strptime(as_of_date_str, "%Y%m%d").date()
                    except ValueError:
                        logger.error(f"Invalid date format for member {member_identifier}")
                        as_of_date = None
                else:
                    as_of_date = None

                # Match against resultData for group/division IDs
                matching_result = next(
                    (rd for rd in resultData if rd.get("MemberIdentifier") == member_identifier),
                    {}
                )
                grp_id = matching_result.get("group_id") or None
                div_id = matching_result.get("division_id") or None
                bus_lvl_5 = matching_result.get("BL5") or None

                resultRows = self._call_emp_grp_bus_lvl_ntwrk_assn_table(grp_id, div_id, planCode, bus_lvl_5, as_of_date)
                logger.info("Derived BL6 from EmpGrpBusLvlNtwrkAssn table without crosswalk for Non-780HO")

                if not resultRows:
                    b16 = ""
                else:
                    resultRow = resultRows[0]
                    b16 = resultRow.get("bus_level_6_id") or ""

                # BL7 - Mandatory
                benefit_xref = self._call_benefit_xref_table(benefit_package_id, as_of_date)
                if not benefit_xref:
                    logger.error("Benefit Xref missing")
                    failed_count += 1
                    error_pairs = self._build_error(None, "missing_benefit_xref")
                    self._reject_member(results, rejection_payloads, member_identifier, error_pairs)
                    continue

                hmo_ppo_indicator = benefit_xref.get("HLTH_HMO_PPO_IND")
                if not hmo_ppo_indicator:
                    logger.error("HMO/PPO indicator missing")

                b17 = self._call_reference_keyword_table(
                    b14 = planCode,
                    hlth_hmo_ppo_ind = hmo_ppo_indicator,
                    as_of_date_obj= as_of_date
                )
                logger.info("Derived BL7 for Non-780HO without crosswalk ")
                if not b17:
                    logger.error("BL7 not found for member")
                    failed_count += 1
                    error_pairs = self._build_error(None, "missing_b17")
                    self._reject_member(results, rejection_payloads, member_identifier, error_pairs)
                    continue

                results.append({
                    "MemberIdentifier": member_identifier,
                    "BL6": b16,
                    "BL7": b17
                })

            if rejection_payloads:
                self._create_rejection_logs(
                    rule_data=None,
                    member_identifier=None,
                    current_run_id=curr_run_id,
                    pipeline_id=pipeline_id,
                    stage_name=stage_name,
                    s3_path=s3_path,
                    rejected_data=rejection_payloads,
                    source_record=members,
                )

            return results

        except Exception as e:
            logger.error("Failed to derive bl6 and bl7 for exchange non-7480H0")
            raise e


    def _call_emp_grp_bus_lvl_ntwrk_assn_table(self, grp_id: str, div_id: str, planCode: str, b15: str, as_of_date: date) -> Optional[list[dict[str, Any]]]:
        """
        Query the empgrp_lvl_bus_lvl table to fetch BL6 and BL7 IDs.

        Args:
            grp_id: Group identifier.
            div_id: Division identifier.
            planCode: Plan code string.
            b15: Bus level 5 identifier.
            effective_date: Effective date to match.

        Returns:
            A list of dictionaries with bus_level_6_id and bus_level_7_id if found,
            otherwise empty list [].
        """
        query = text("""
            select trim(bus_level_6_id) as bus_level_6_id,
                 trim(bus_level_7_id) as bus_level_7_id
            from reference.empgrp_lvl_bus_lvl
            where trim(empgrp_level_1_id) = trim(:grp_id)
              and trim(empgrp_level_2_id) = trim(:div_id)
              and trim(bus_level_4_id)    = trim(:planCode)
              and trim(bus_level_5_id)    = trim(:b15)
              and :as_of_date between effective_date and end_date;
        """)

        with self.sql_alchmey_session.session() as session:
            rows = session.execute(
                query, {"grp_id": grp_id, "div_id": div_id, "planCode": planCode, "b15": b15, "as_of_date": as_of_date}).mappings().all()

        if not rows:
            logger.info("No matching bus_lvl_6 and bus_lvl_7 record found.")
            return []

        return [
            {
            "bus_level_6_id": row.get("bus_level_6_id"),
            "bus_level_7_id": row.get("bus_level_7_id")
            }
            for row in rows
        ]

    def _call_benefit_xref_table(self, benefit_package_id: str, as_of_date_obj: date) -> Optional[Dict[str, Any]]:
        query = text("""
            SELECT
                TRIM(HLTH_HMO_PPO_IND) AS hlth_hmo_ppo_ind
            FROM reference.NPS_GBX_COV
            WHERE TRIM(BENEFIT_PACKAGE) = TRIM(:benefit_package_id)
            AND :as_of_date_obj BETWEEN EFF_DT AND CNCL_DT
        """)

        with self.sql_alchmey_session.session() as session:
            row = session.execute(
                query, {"benefit_package_id": benefit_package_id,
                        "as_of_date_obj": as_of_date_obj
                    }
            ).mappings().first()

        if not row:
            logger.info("No matching Benefit xref record found.")
            return None
        return {
            "HLTH_HMO_PPO_IND": row.get("hlth_hmo_ppo_ind")
        }

    def _call_reference_keyword_table(self, b14: str, hlth_hmo_ppo_ind:str, as_of_date_obj: date) -> Optional[str]:

        query = text("""
                SELECT
                    SUBSTR(TRIM(internal_kwd_desc), 1, 12) AS b17
                FROM reference.reference_keyword
                WHERE reference_kwd_seq_id = 1
                AND TRIM(bus_level_4_id) = TRIM(:b14)
                AND TRIM(code_catg_id) = '5B7'
                AND TRIM(code_value_id) = TRIM(:hlth_hmo_ppo_ind)
                AND effective_date <= :as_of_date_obj
                AND void_flag = 'N'
                ORDER BY effective_date DESC
                """)
        with self.sql_alchmey_session.session() as session:
            row = session.execute(
                query, {"b14": b14,
                        "hlth_hmo_ppo_ind": hlth_hmo_ppo_ind,
                        "as_of_date_obj" : as_of_date_obj
                    }
            ).mappings().first()

        if not row:
            logger.info("No matching Reference Keyword record found.")
            return None
        return row.get("b17")

    def derive_benefit_package_without_xwalk(self, pipeline_id: str, s3_path: str, curr_run_id: str, stage_name: str, s3JsonData: Dict[str, Any], src_file_chunk_desc_raw: List[Dict[str, Any]], resultData: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """ 
        Derive Benefit Package ID and CDH Product Type from 834 transaction without using crosswalk.

        This implements the following acceptance criteria:

        - AC1, AC2: CDH Product Type derivation from HD04 (second occurrence, 'CDH' in pos 1-3, data in pos 6-8).
        - AC3, AC4, AC5, AC8: Benefit Package ID derived from NPS Pkg Code (NPSPKGCODE = 'Y') using MTV_GMF_PKGCV.
        - AC6, AC7, AC9: Benefit Package ID derived directly from HD04 when NPSPKGCODE = 'N'.

        Behavior:
        - Uses HD04 first occurrence as the benefit package / NPS package code.
        - Uses HD04 second occurrence to determine CDH Product Type when applicable.
        - Uses group_id, division_id, and As_of_Date for NPSPKGCODE = 'Y' lookups.
        - Uses rejection payloads for error scenarios via _reject_member().       
        """

        logger.info("Starting Benefit Package derivation without crosswalk")

        # Extract header and member rows from the source chunk
        header = next((d for d in src_file_chunk_desc_raw if isinstance(d, dict) and "PlanCode" in d), {})
        members = [d for d in src_file_chunk_desc_raw if isinstance(d, dict) and "MemberIdentifier" in d]

        nps_pkg_code = header.get("NPSPKGCODE") or "N"

        results = []
        rejection_payloads = []
        failed_count = 0

        try:
            for member in members:

                logger.info("Processing member for Benefit Package derivation")

                member_id = member.get("MemberIdentifier")

                as_of_date_str = member.get("As_of_Date")
                if as_of_date_str:
                    try:
                        as_of_date = datetime.strptime(as_of_date_str, "%Y%m%d").date()
                    except ValueError:
                        logger.error(f"Invalid date format for member {member_id}")
                        as_of_date = None
                else:
                    as_of_date = None

                result_set = next((item for item in resultData if item.get("MemberIdentifier") == member_id), None)
                group_id = result_set.get("group_id") if result_set else None
                div_id = result_set.get("division_id") if result_set else None

                # Extract HD04 values from json
                hd04_values = self._extract_hd04_values(s3JsonData, member_id)
                logger.info("HD04 values extracted from json")

                benefit_package_id = None
                cdh_product_type = None

                # Handle missing HD04 values
                if len(hd04_values) == 0:
                    # No HD04 data at all
                    logger.error("Missing HD04 values in json")
                    if nps_pkg_code == "N":
                        # AC7: NPSPKGCODE = N and benefit package missing
                        error_pairs = self._build_error(None, "benefit_missing")
                        self._reject_member(results, rejection_payloads, member_id, error_pairs)
                        continue

                # First HD04 always considered present logically (may be empty string)
                hd04_first = hd04_values[0]
                hd04_second = hd04_values[1]
                logger.info("Extracted both occurrences of HD04")

                # --------------------------------------------------
                # CDH LOGIC (AC1, AC2, AC8, AC9)
                # - CDH indicator present when second HD04 starts with 'CDH' in positions 1-3.
                # - CDH Product Type is in positions 6-8 (1-based), i.e., indices [5:8].
                # --------------------------------------------------
                if hd04_second and len(hd04_second) >= 3 and hd04_second[0:3] == "CDH":
                    # CDH indicator present
                    logger.info("CDH indicator found in HD04 second occurrence")
                    if len(hd04_second) >= 8 and hd04_second[5:8].strip():
                        # AC1, AC8, AC9: data present in positions 6-8
                        cdh_product_type = hd04_second[5:8].strip()
                    else:
                        # [Not mandatory] AC2: CDH indicator present but no data in positions 6-8
                        cdh_product_type = None

                if nps_pkg_code == "Y":
                    # MODE A - NPSPKGCODE = Y (AC3, AC4, AC5, AC8)
                    logger.info("NPSPKGCODE = Y, processing NPS package code logic")
                    pkg_value = (hd04_first or "").strip()

                    # AC5: Non-numeric NPS package code
                    if not pkg_value.isdigit():
                        logger.error("HD04 first occurrence is non-numeric")
                        error_pairs = self._build_error(None, "benefit_not_numeric")
                        self._reject_member(results, rejection_payloads, member_id, error_pairs)
                        continue
                    else:
                        pkg_num = int(pkg_value)

                        # AC4: Numeric but not between 001 and 255
                        if not (1 <= pkg_num <= 255):
                            logger.error("HD04 first occurrence not between 001 and 255")
                            error_pairs = self._build_error(None, "benefit_out_of_range")
                            self._reject_member(results, rejection_payloads, member_id, error_pairs)
                            continue
                        else:
                            # AC3 / AC8: Valid NPS package code, use reference table to derive Benefit Package ID
                            logger.info("Valid HD04 first occurrence, calling reference table")
                            benefit_package_id = self._call_benefit_package_ref_table(pkg_value, group_id, div_id, as_of_date)

                else:
                    # MODE B - NPSPKGCODE = N (AC6, AC7, AC9)
                    logger.info("NPSPKGCODE = N, processing non-NPS package code logic")
                    if not (hd04_first or "").strip():
                        # AC7: Benefit Package missing when NPSPKGCODE = N
                        logger.error("Benefit Package missing for member")
                        error_pairs = self._build_error(None, "benefit_missing")
                        self._reject_member(results, rejection_payloads, member_id, error_pairs)
                        continue
                    else:
                        # AC6 / AC9: Direct mapping of HD04 first occurrence to Benefit Package ID
                        logger.info("Direct mapping of HD04 first occurrence to Benefit Package ID")
                        benefit_package_id = hd04_first.strip()

                result_entry = {
                    "MemberIdentifier": member_id,
                }

                if benefit_package_id:
                    result_entry["BenefitPackageID"] = benefit_package_id

                if cdh_product_type:
                    result_entry["CDHProductType"] = cdh_product_type

                results.append(result_entry)

            # --- Log rejections ---
            if rejection_payloads:
                self._create_rejection_logs(
                    rule_data=None,
                    member_identifier=None,
                    current_run_id=curr_run_id,
                    pipeline_id=pipeline_id,
                    stage_name=stage_name,
                    s3_path=s3_path,
                    rejected_data=rejection_payloads,
                    source_record=members,
                )

            logger.info(f"Total failed responses in benefit package derivation: {failed_count}")
            return results

        except Exception as e:
            logger.error(f"Error in derive_benefit_package_without_xwalk: {str(e)}")
            raise

    def _extract_hd04_values(self, parsed_json, member_id):
        hd04_values = []
        base_key = "MemberHealthCoveragePlanCoverageDescription"
        transactions = parsed_json.get("Interchange", {}).get("Transactions", [])

        for txn in transactions:
            for member in txn.get("MemberLevelDetailSegments", []):
                if member.get("2100ASegmentNM1MemberName", {}).get("MemberIdentifierSSN") != member_id:
                    continue

                hc_segments = member.get("2300SegmentHDHealthCoverage", {})
                if isinstance(hc_segments, dict):
                    hc_segments = [hc_segments]

                for hc in hc_segments:
                    for key, value in hc.items():

                        # Dynamic match:
                        # Key starts with base_key AND ends with a digit
                        if key.startswith(base_key) and key[len(base_key):].isdigit():

                            hd04_values.append(value)

                            # Stop after first two occurrences
                            if len(hd04_values) == 2:
                                return hd04_values

        return hd04_values

    def _call_benefit_package_ref_table(self, cdh_product_type, group_id, div_id, effective_date):
        query = text("""
            select ben_pkg as benefit_package_id
            from reference.mtv_gmf_pkgcv
            where TRIM(nps_pkg_code) = TRIM(:cdh_product_type)
            and TRIM(grp_base) = TRIM(:group_id)
            and TRIM(grp_sec) = TRIM(:div_id)
            and eff_dt = :effective_date
        """)

        with self.sql_alchmey_session.session() as session:
            row = session.execute(query, {
                "cdh_product_type": cdh_product_type,
                "group_id": group_id,
                "div_id": div_id,
                "effective_date": effective_date
            }).mappings().first()

        if not row:
            logger.info("No matching benefit package record found.")
            return None

        return row["benefit_package_id"]

    def derive_bl6_bl7_without_xwalk(self, src_file_chunk_desc_raw: List[Dict[str, Any]], resultData: List[Dict[str, Any]], curr_run_id: str, pipeline_id: str, stage_name: str, s3_path: str) -> List[Dict[str, Any]]:
        """
        Derives Business Level 6 (BL6) and Business Level 7 (BL7) for historical 834
        transactions without using the crosswalk process.

        Logic Summary:
        - Reads EMPGRP_LVL_BUS_LVL using Group ID, Division ID, Plan Code (BL4),
          Participating Plan Code (BL5), and Effective Date.
        - BL6 is always taken from the first returned row; if no rows exist, BL6 = "".
        - BL7 derivation:
            • If DERIVBLSBLNA = 'Y' and exactly one row exists -> BL7 comes from the table.
            • Otherwise -> BL7 is derived via Benefit XREF + Reference Keyword lookup.
        - Error handling:
            • Missing BL7 in single-row/Y scenario -> reject.
            • Missing Benefit XREF -> error NAAEE06558.
            • Failed BL7 keyword lookup -> error ME0N607501.

        Returns a list of dicts containing MemberIdentifier, BL6, and BL7, and logs
        rejections according to business rules.
        """

        logger.info("Starting BL6 and BL7 derivation process without crosswalk for historical file")

        results = []
        rejection_payloads = []
        failed_count = 0

        # Extract header + members
        header = next((d for d in src_file_chunk_desc_raw if isinstance(d, dict) and "PlanCode" in d), {})
        members = [d for d in src_file_chunk_desc_raw if isinstance(d, dict) and "MemberIdentifier" in d]

        derivblsblna = (header.get("DERIVBLSBLNA") or "").strip()
        planCode = header.get("PlanCode")

        try:
            for member in members:
                logger.info("Processing member for BL6/BL7 derivation")

                member_id = member.get("MemberIdentifier")

                # Parse As-of-Date
                as_of_date_str = member.get("As_of_Date")
                if as_of_date_str:
                    try:
                        as_of_date = datetime.strptime(as_of_date_str, "%Y%m%d").date()
                    except ValueError:
                        logger.error(f"Invalid date format for member {member_id}")
                        as_of_date = None
                else:
                    as_of_date = None

                # Match resultData row
                result_set = next((item for item in resultData if item.get("MemberIdentifier") == member_id), None)
                if not result_set:
                    logger.error(f"No resultData found for member {member_id}")
                    continue

                group_id = result_set.get("group_id")
                div_id = result_set.get("division_id")
                bus_lvl_5 = result_set.get("BL5")
                benefit_package_id = result_set.get("BenefitPackageID")

                # Query EMPGRP_LVL_BUS_LVL
                resultRows = self._call_emp_grp_bus_lvl_ntwrk_assn_table(group_id, div_id, planCode, bus_lvl_5, as_of_date)

                row_count = len(resultRows) if resultRows else 0

                # BL6 DERIVATION

                if row_count == 0:
                    # AC4 / AC5 scenario: No BL6 match -> BL6 optional -> set ""
                    bl6 = ""
                else:
                    # AC1, AC2, AC3, AC6: Always take BL6 from FIRST ROW
                    resultRow = resultRows[0]
                    bl6 = resultRow.get("bus_level_6_id") or ""

                # BL7 DERIVATION
                # CASE 1: DERIVBLSBLNA = Y AND SINGLE ROW -> BL7 comes from table (AC1)
                if derivblsblna == "Y" and row_count == 1:
                    b17 = resultRow.get("bus_level_7_id")
                    if not b17:
                        logger.error("BL7 missing in EMPGRP_LVL_BUS_LVL for single-row Y case")
                        failed_count += 1
                        error_pairs = self._build_error(None, "missing_b17")
                        self._reject_member(results, rejection_payloads, member_id, error_pairs)
                        continue

                else:
                    # CASE 2: MULTIPLE ROWS OR DERIVBLSBLNA != Y -> BL7 from Benefit XREF (AC2, AC3, AC4, AC5, AC6)

                    benefit_xref = self._call_benefit_xref_table(benefit_package_id, as_of_date)
                    if not benefit_xref:
                        # AC4: No match in Benefit XREF -> error NAAEE06558
                        logger.error("Benefit XREF missing")
                        failed_count += 1
                        error_pairs = self._build_error(None, "missing_benefit_xref")
                        self._reject_member(results, rejection_payloads, member_id, error_pairs)
                        continue

                    hmo_ppo_indicator = benefit_xref.get("HLTH_HMO_PPO_IND")
                    if not hmo_ppo_indicator:
                        logger.error("HMO/PPO indicator missing in Benefit XREF")

                    b17 = self._call_reference_keyword_table(bl4=planCode, hlth_hmo_ppo_ind=hmo_ppo_indicator, as_of_date_obj=as_of_date)

                    if not b17:
                        # AC6: Keyword lookup fails -> error ME0N607501
                        logger.error("BL7 keyword lookup failed")
                        failed_count += 1
                        error_pairs = self._build_error(None, "missing_b17")
                        self._reject_member(results, rejection_payloads, member_id, error_pairs)
                        continue

                results.append({
                    "MemberIdentifier": member_id,
                    "BL6": bl6,
                    "BL7": b17
                })

            # Write rejection logs if needed
            if rejection_payloads:
                self._create_rejection_logs(
                    rule_data=None,
                    member_identifier=None,
                    current_run_id=curr_run_id,
                    pipeline_id=pipeline_id,
                    stage_name=stage_name,
                    s3_path=s3_path,
                    rejected_data=rejection_payloads,
                    source_record=members,
                )

            return results
        except Exception as e:
            logger.error("Failed to derive bl6 and bl7 without xwalk")
            raise e
        



