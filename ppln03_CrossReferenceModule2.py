import json, logging, sys
from datetime import datetime
from typing import List, Dict, Any
from sqlalchemy import text
from edge.building_blocks.ConfigLoader import loadEnvironmentConfig
from edge.building_blocks.Logger import Logger
from edge.building_blocks.ExitCodesConstant import ExitCodesConstant
from edge.building_blocks.db.pipeline_data_access import PipelineDataAccess
from edge.building_blocks.db.session_manager import DBSessionManager


logger = Logger.get_logger(__name__)

# Initialize logging to capture operational events and audit trail
# logging.basicConfig(level=logging.INFO)
# log = logging.getLogger(__name__)

class CrossReferenceModule:
    def __init__(self):
        self.config = loadEnvironmentConfig()
        self.msglogging = MessageLogging()
        self.exit_codes = ExitCodesConstant()
        self.data_access = PipelineDataAccess()
        self.session_manager = DBSessionManager()

    def process(self, run_id, ppln_id, stg_name, stg_seq, s3_path, json_file_name):
        # Retrieve enrollment crosswalk flag from keyword reference table
        self.ppln_id= ppln_id
        self.stg_seq = stg_seq
        self.stg_name = stg_name
        self.FK_CODE_CATG_ID = self.config["FK_CODE_CATG_ID"]
        self.FK_CODE_VALUE_ID = self.config["FK_CODE_VALUE_ID"]
        self.void_flag = self.config["void_flag"]
        self.code_catg_id = self.config["code_catg_id"]
        self.parsed_json = {}
        self.method_name = '{"Class": "CrossReferenceModule", "Method": "process"}'
        self.file_type = None
        plancode = None
        ct_plancode = None
        useenrlxwalk = None
        enrlxwlkhist = None
        enrlxwlkexch = None

        # Initialize module with pipeline run identifier
        self.run_id = run_id

        # Retrieve decision parameters for the current pipeline run
        # Fetch decision parameters from control table for the given run
        error_code = ''
        self.error_data = {}
        self.status = "Success"
        plancode = None
        ct_plancode = None

        try:
            chunk_desc = self.data_access.get_stage_execution(self.run_id)
            raw_json = json.loads(chunk_desc.get('src_file_chunk_desc'))
            self.file_type = raw_json.get("file_type")
        except Exception as e:
            self.error_data = self.exit_codes["READ_JSON_FAILURE"]
            self.run_id = self.msglogging.logging_stg(self.ppln_id,self.stg_name,self.stg_seq,"Failed",s3_path, json_file_name)
            self.msglogging.logging_decsn(self.run_id,self.ppln_id,self.stg_seq,self.error_data,self.method_name)
            raise ValueError(f"{self.error_data}")

        if self.file_type is None:
            self.error_data = self.exit_codes["READ_JSON_FAILURE"]
            self.run_id = self.msglogging.logging_stg(self.ppln_id,self.stg_name,self.stg_seq,"Failed",s3_path, json_file_name)
            self.msglogging.logging_decsn(self.run_id,self.ppln_id,self.stg_seq,self.error_data,self.method_name)
            raise ValueError(f"{self.error_data}")
        if self.file_type not in ["Historical", "Exchange-Regular"]:
            self.error_data = self.exit_codes["FILE_TYPE_FAILURE"]
            self.run_id = self.msglogging.logging_stg(self.ppln_id,self.stg_name,self.stg_seq,"Failed",s3_path, json_file_name)
            self.msglogging.logging_decsn(self.run_id,self.ppln_id,self.stg_seq,self.error_data,self.method_name)
            raise ValueError(f"{self.error_data}")

        interchangesenderid = raw_json.get("InterchangeHeaderSenderID")
        # logging.info(f"Extracted 'interchangesenderid' from JSON field: {interchangesenderid}")
        logger.info("Extracted 'interchangeheadersenderid' from JSON field:")
        self.threecharsenderid = None

        if interchangesenderid:
            self.threecharsenderid = interchangesenderid.split("-", 1)[0][:3]
            if len(self.threecharsenderid) != 3:
                # error_code = "NAAEE06513 - Member Business Level 4 value not in BU table."
                error_code = "NAAEE06513"
                logging.error(
                    f"InterchangeHeaderSenderID is not 3 characters long. "
                    f"Assigned error code: {error_code}"
                )
                self.run_id = self.msglogging.logging_stg(self.ppln_id,self.stg_name,self.stg_seq,"Failed",s3_path, json_file_name)
                self.msglogging.logging_decsn(self.run_id,self.ppln_id,self.stg_seq,self.error_data,self.method_name)
                sys.exit(1)
            logger.info("Extracted first three characters from InterchangeHeaderSenderID:")
        else:
            # error_code= "NAAEE06513 - Member Business Level 4 value not in BU table."
            error_code= "NAAEE06513"
            self.run_id = self.msglogging.logging_stg(self.ppln_id,self.stg_name,self.stg_seq,"Failed",s3_path, json_file_name)
            self.msglogging.logging_decsn(self.run_id,self.ppln_id,self.stg_seq,self.error_data,self.method_name)
            logging.error(f"InterchangeHeaderSenderID- is not 3 characters long. Assigned error code: {error_code}")
            sys.exit(1)

        logger.info("Extracted first three characters from InterchangeHeaderSenderID:")

        result_xwalk = self._getEnrlXwalk()
        logger.info("result_xwalk:")

        if result_xwalk and len(result_xwalk) > 0:
            plancode = result_xwalk[0].get('plan_code')
            ct_plancode = result_xwalk[0].get('ct_plancode')
            useenrlxwalk = result_xwalk[0].get('useenrlxwalk')
            enrlxwlkhist = result_xwalk[0].get('enrlxwlkhist')
            enrlxwlkexch = result_xwalk[0].get('enrlxwlkexch')
            npspkgcode = result_xwalk[0].get('NPSPKGCODE')
            derivblslna = result_xwalk[0].get('DERIVBLSLNA')
        else:
            logger.warning("Enrollment crosswalk is None or empty")
            error_code= "NAAEE06513"
            decsn_param = {**self.exit_codes["CROSSREFERENCE_PROCESS_FAILURE"], "data": [{"error_code": error_code}]}
            self.run_id = self.msglogging.logging_stg(self.ppln_id,self.stg_name,self.stg_seq,"Failed",s3_path, json_file_name)
            self.msglogging.logging_stg_update(self.run_id,self.ppln_id,self.stg_seq,"Failed",{"error_code": error_code})
            self.msglogging.logging_decsn(self.run_id,self.ppln_id,self.stg_seq,decsn_param,self.method_name)
            logging.error(f"Missing value from BU table: {error_code}")

        if plancode is None and len(ct_plancode) == 5:
            # error_code= "NAAEE06513 - Member Business Level 4 value not in Membership Configuration Table."
            error_code= "NAAEE06513"
            self.run_id = self.msglogging.logging_stg(self.ppln_id,self.stg_name,self.stg_seq,"Failed",s3_path, json_file_name)
            self.msglogging.logging_decsn(self.run_id,self.ppln_id,self.stg_seq,self.error_data,self.method_name)
            logging.error(f"PlanCode- is not in Membership Configuration Table.. Assigned error code: {error_code}")

        elif len(plancode) != 5:
            # error_code= "NAAEE06513 - Member Business Level 4 value not in BU table."
            error_code= "NAAEE06513"
            self.run_id = self.msglogging.logging_stg(self.ppln_id,self.stg_name,self.stg_seq,"Failed",s3_path, json_file_name)
            self.msglogging.logging_decsn(self.run_id,self.ppln_id,self.stg_seq,self.error_data,self.method_name)
            logging.error(f"PlanCode- is not a valid 5 characters long. Assigned error code: {error_code}")
        else:
            logger.info("BL04 Plan code derived successfully.")

        logger.info("Derived user enrollment crosswalk path from reference table:")

        plancode = plancode if plancode else ct_plancode

        err_cd = self.exit_codes["CROSSREFERENCE_PROCESS_SUCCESS"]
        decsnParams = {**err_cd, 'data': [{"PlanCode": plancode, "USEENRLXWALK": useenrlxwalk, "ENRLXWLKHIST": enrlxwlkhist, "ENRLXWLKEXCH": enrlxwlkexch, "NPSPKGCODE": npspkgcode, "DERIVBLSLNA": derivblslna}]}
        stgdecsnParams = {"PlanCode": plancode, "USEENRLXWALK": useenrlxwalk, "ENRLXWLKHIST": enrlxwlkhist, "ENRLXWLKEXCH": enrlxwlkexch, "NPSPKGCODE": npspkgcode, "DERIVBLSLNA": derivblslna }
       
        logger.info("Successfully appended PlanCode and USEENRLXWALK to the existing JSON payload")

        self.run_id = self.msglogging.logging_stg(self.ppln_id,self.stg_name,self.stg_seq,"In Progress",s3_path, json_file_name)
        self.msglogging.logging_decsn(self.run_id,self.ppln_id,self.stg_seq,decsnParams,self.method_name)

        logger.info("result_xwalk ")
        return self.run_id, stgdecsnParams, self.file_type
        
    def _getEnrlXwalk(self):
        # Retrieve enrollment crosswalk flag from keyword reference table
        read_query = f"""
            SELECT DISTINCT TRIM(bus_level_4_ID) AS plan_code,
            (
                SELECT trim(code_value_id)
                FROM reference.code_translation
                WHERE trim(code_catg_id) = '{self.code_catg_id}'
                  AND trim(external_cd_value) = '{self.threecharsenderid}'
            ) AS ct_plancode,
            TRIM(SUBSTR(INTERNAL_KWD_DESC,180,1)) AS USEENRLXWALK,
            TRIM(SUBSTR(INTERNAL_KWD_DESC,190,1)) AS ENRLXWLKEXCH,
            TRIM(SUBSTR(INTERNAL_KWD_DESC,191,1)) AS ENRLXWLKHIST,
            TRIM(SUBSTR(INTERNAL_KWD_DESC,181,1)) AS NPSPKGCODE,
            TRIM(SUBSTR(INTERNAL_KWD_DESC,239,1)) AS DERIVBLSLNA
            FROM reference.reference_keyword
            WHERE TRIM(CODE_CATG_ID) = '{self.FK_CODE_CATG_ID}'
              AND TRIM(CODE_VALUE_ID) = '{self.FK_CODE_VALUE_ID}'
              AND trim(void_flag) = '{self.void_flag}'
              AND TRIM(bus_level_4_ID) IN (
                SELECT trim(code_value_id)
                FROM reference.code_translation
                WHERE trim(code_catg_id) = '{self.code_catg_id}'
                  AND trim(external_cd_value) = '{self.threecharsenderid}'
            );
        """

        with self.session_manager.session() as session:
            useenrlxwalk = session.execute(text(read_query)).mappings().all()

        if not useenrlxwalk:
            return None
        return useenrlxwalk

class IndependentSegments:
    def _get_as_of_date(self, dateseg):
        self.result_aod = {}

        if not dateseg:
            return {
                "As_of_Date": None,
                "As_of_Date_Error_Code": "MEHPI01525"
            }

        priority = ["356", "303", "357"]

        selected = None

        for code in priority:  # priority first
            for i in range(1, 25):  # check segments 1-24
                idx = str(i)

                q_key = f"MemberDateTimeQualifier{idx}"
                qualifier = dateseg.get(q_key)

                # Skip missing or empty qualifiers
                if not qualifier:
                    continue

                # Match found
                if qualifier == code:
                    selected = {
                        "qualifier": qualifier,
                        "format": dateseg.get(f"MemberDateTimePeriodFormatQualifier{idx}"),
                        "value": dateseg.get(f"MemberDateTimePeriod{idx}")
                    }
                    break

            if selected:
                break

        if not selected:
            return {
                "As_of_Date": None,
                "As_of_Date_Error_Code": "MERORU00505"
            }

        date = selected.get("value")
        fmt = selected.get("format")

        valid = (
            (fmt == "D8" and isinstance(date, str) and len(date) == 8) or
            (fmt == "RD8" and isinstance(date, str) and len(date) == 17)
        )

        if valid:
            logger.info(f"AS of Date derived from 2000 loop {selected.get("qualifier")} date section.")
            return {"As_of_Date": date}
        
        logging.error(f"{self.result_aod.get("As_of_Date_Error_Code")}")
        return {
            "As_of_Date": date,
            "As_of_Date_Error_Code": "MERORU00505"
        }

    def _resolve_subsidy_indicator(self, S3JsonData):
        """Resolves the Subsidy Indicator from Members' AdditionalReportingCategories array."""
        indicator = "N"

        if not S3JsonData:
            logger.info("Subsidy indicator json is empty.")
            logger.info("Subsidy indicator derived successfully.")#needed for integration testing

            return {
                "SubsidyIndicator": indicator
            }

        try:
            rc = S3JsonData.get("2750SegmentNReportingCategory1", {})
            rc_ref = S3JsonData.get("2750SegmentREFReportingCategoryReference", {})

            amount = 0.0

            # Only proceed if the main category matches
            if (rc.get("MemberReportingCategoryIdentifier") == "75" and
                rc.get("MemberReportingCategoryName") == "APTC AMT"):

                for idx in range(1, 17): # 1 to 16
                    q_key = f"MemberReportingREFReportingCategoryQualifier{idx}"
                    id_key = f"MemberReportingREFReportingCategoryReferenceID{idx}"

                    qualifier = rc_ref.get(q_key)

                    # Skip empty or missing qualifiers
                    if not qualifier:
                        continue

                    # Match found -> stop immediately
                    if qualifier == "9V":
                        amount = float(rc_ref.get(id_key, "0"))
                        break

            if amount > 0:
                indicator = "Y"

        except Exception as e:
            logger.info(f"Subsidy indicator exception: {e}.")

        logger.info("Subsidy indicator derived successfully.")#needed for integration testing

        return {
            "SubsidyIndicator": indicator
        }
        
class EnrollmentSourceProductResolver:
    """
    Resolves the source of enrollment data based on pipeline metadata and reference mappings.
    Determines whether to use ISA Sender ID or external crosswalk values for member source identification.
    """

    def __init__(self):
        """
        Initializes the resolver with a specific run ID and sets up required dependencies.
        """
        self.method_name = '{"class": "EnrollmentSourceResolver", "method":"resolve"}'
        self.msglogging = MessageLogging()
        self.exit_codes = ExitCodesConstant()
        self.is_class = IndependentSegments()

    def resolve(self, S3JsonData, PriorClassData, ppln_id, stg_seq):
        """
        Main method to resolve enrollment source based on pipeline metadata and reference keyword lookup.
        """
        self.runid = int(PriorClassData[0])
        self.parsed_json = S3JsonData
        self.USEENRLXWALK = PriorClassData[1].get('USEENRLXWALK','')
        self.ENRLXWLKHIST = PriorClassData[1].get('ENRLXWLKHIST','')
        self.ENRLXWLKEXCH = PriorClassData[1].get('ENRLXWLKEXCH','')
        self.file_type = PriorClassData[2]
        self.plancode_output = PriorClassData[1]
        self.ppln_id = int(ppln_id)
        self.stg_seq = int(stg_seq)
        error_code = {}

        if self.parsed_json.get('Interchange'):
            self.transaction = self.parsed_json.get('Interchange', {}).get('Transactions', [])
            self.isa_senderid = self.parsed_json.get('Interchange', {}).get('ISASegmentInterchangeControlHeader', {}).get('InterchangeHeaderSenderID', '')
        else:
            error_code = self.exit_codes["READ_JSON_FAILURE"]
            self.msglogging.logging_decsn(self.runid,self.ppln_id,self.stg_seq,error_code,self.method_name)
            sys.exit(1)

        if not self.transaction:
            error_code = self.exit_codes["READ_JSON_FAILURE"]
            self.msglogging.logging_decsn(self.runid,self.ppln_id,self.stg_seq,error_code,self.method_name)
            sys.exit(1)

        if (self.file_type in ["Historical"] and self.ENRLXWLKHIST in ["N", " ", ""]) or \
           (self.file_type in ["Exchange-Regular"] and self.ENRLXWLKEXCH in ["N", " ", ""]):
            output = self._loop_2000_details('isa')
            result = 'ISA Source ID'
        elif (self.file_type in ["Historical"] and self.ENRLXWLKHIST in ["Y", "y"]) or \
             (self.file_type in ["Exchange-Regular"] and self.ENRLXWLKEXCH in ["Y", "y"]):
            output = self._loop_2000_details('external')
            result = 'External XWalk Source ID'
        else:
            # error_code = 'MEORU00300 - Enrollment Crosswalk record not found'
            error_code = 'MEORU00300'
            self.msglogging.logging_decsn(self.runid,self.ppln_id,self.stg_seq,error_code,self.method_name)
            raise ValueError(f"{error_code}")

        return output
    
    def _loop_2000_details(self, xwlak):
        """
        Iterates through member transactions to extract source identifiers based on the crosswalk flag.
        """
        self.isa_members_source_details = []
        record = {}
        result = None
        subsidyIndicator = {}
        self.status = "Success"
        member_level = None

        for members in self.transaction:
            member_details = members.get('MemberLevelDetailSegments', [])
            for attribute in member_details:

                member_level = attribute.get("2000SegmentINSMemberDetail", {}).get("MemberDetailIndividualRelationshipCode")
                if member_level == "18":
                    member_level = "Subscriber"
                elif member_level:
                    member_level = "Dependent"

                full_name = f"{attribute.get('2100ASegmentNMMemberName1', {}).get('MemberNameFirst', '')} {attribute.get('2100ASegmentNMMemberName1', {}).get('MemberNameLast', '')}".strip()
                member_id = attribute.get('2100ASegmentNMMemberName1', {}).get('MemberIdentifierSSN', '').strip()

                record = {"MemberIdentifier":member_id, "Member_Name": full_name}

                result_aod = self.is_class.get_as_of_date(attribute.get("2000SegmentDTPMemberLevelDates",{}))
                record.update(result_aod)

                subsidyIndicator= self.is_class._resolve_subsidy_indicator(attribute)
                record.update(subsidyIndicator)

                if Xwlak == 'isa':

                    #Resolving the Source ID for each number
                    source_result = self._get_source_id(self.isa_senderid,Xwlak)
                    record.update(source_result)

                    #Resolving the Product ID for each member
                    prod_result = self._get_product_id(attribute,Xwlak,member_level)
                    record.update(prod_result)

                    self.isa_members_source_details.append(record)

                elif Xwlak == 'external':

                    #Resolving the Source ID for each member
                    result_source = self._get_source_id(attribute,Xwlak)
                    record.update(result_source)

                    #Resolving the Product ID for each member
                    result_prod = self._get_product_id(attribute,Xwlak,member_level)
                    record.update(result_prod)

                    #Appending each member record with all details
                    self.isa_members_source_details.append(record)

            #Writing all members records into the db table

            err_cd = self.exit_codes["CROSSREFERENCE_PROCESS_SUCCESS"]
            err_cd = self.exit_codes["CROSSREFERENCE_PROCESS_SUCCESS"]
            decsnParams = {**err_cd, 'data': self.isa_members_source_details}
           
            self.msglogging.logging_decsn(self.runid,self.ppln_id,self.stg_seq,decsnParams,self.method_name)
            self.isa_members_source_details.insert(0,self.plancode_output)
            self.msglogging.logging_stg_update(self.runid,self.ppln_id,self.stg_seq,self.status,self.isa_members_source_details)

            # logging.info(f'{result} successful: {self.isa_members_source_details}')
            return self.isa_members_source_details
        
    def _get_source_id(self, source_ref, xwalk):
        self.source_result = {}
        groupid = None
        divisionid = None
        source_id = None

        # ISA path
        if xwalk == 'isa':
            if source_ref:
                self.source_result = {"Source_id": source_ref}
                logger.info("Source ID derived successfully from ISA06.")
            else:
                self.source_result = {"Source_id": source_ref, "SourceID_Error_Code": "MEORU00300"}
                logging.error(self.source_result["SourceID_Error_Code"])
            return self.source_result
        
        # External XWalk path
        elif xwalk == "external":
            ref_policy = source_ref.get('2000SegmentREFMemberPolicyNumber', {})
            ref_supp = source_ref.get('2000SegmentREFMemberSupplemental', {})

            if ref_policy.get('MemberPolicyReferenceIDQualifier') == '1L':
                groupid = ref_policy.get('MemberPolicyReferenceIdentification')

            for idx in range(1,14):
                if ref_supp.get(f'MemberSupplementalReferenceIDQualifier{idx}') == 'DX':
                    divisionid = ref_supp.get(f'MemberSupplementalReferenceIdentification{idx}')
                    break

            if groupid:
                source_id = groupid + (divisionid or "")
                self.source_result = {"Source_id": source_id}
                logger.info("Source ID derived successfully from 2000 loop REF.")
            else:
                self.source_result = {"Source_id": None, "SourceID_Error_Code": "MEORU02501"}
                logging.error(self.source_result["SourceID_Error_Code"])

            return self.source_result


    def _get_product_id(self,prod_ref,xwalk,member_level):
        self.prod_result = {}
        productid = None
        # ProductID_Error_Code = {
        #         "Subscriber": "MEHPI01525 - Subscriber 2300 loop is required to read the Enrollment Crosswalk table",
        #         "Dependent": "MEHPI01526 - Dependent 2300 loop is required to read the Enrollment Crosswalk table"
        #         }.get(member_level, "Subscriber")

        ProductID_Error_Code = {
                "Subscriber": "MEHPI01525",
                "Dependent": "MEHPI01526"
        }.get(member_level, "Subscriber")

        #Resolving Product ID based on Xwalk Path
        if xwalk == 'isa':
            if prod_ref:
                ref = prod_ref.get('2300SegmentREFHealthCoveragePolicyNumber',{})
                for idx in range(1, 15): # 1 to 15
                    key = f"MemberHealthCoverageREFQualifier{idx}"
                    value = ref.get(key)
                    if value and value == 'CE': # not None, not empty, not ""
                        self.prod_result = {"Product_ID": ref.get(f'MemberHealthCoverageREFIdentification{idx}')}
                        productid = ref.get(f'MemberHealthCoverageREFIdentification{idx}')
                        break

                if not productid or productid.isspace():
                    # self.prod_result = {"Product_ID": productid, "ProductID_Error_Code": "MEORU03501 - Product ID is required when Search Type is Inbound (I)"}
                    self.prod_result = {"Product_ID": productid, "ProductID_Error_Code": "MEORU03501"}
                    logging.error(f"Product ID Error {self.prod_result.get("ProductID_Error_Code")}")
                else:
                    logger.info(f"{member_level} Prod ID derived successfully from 2300 loop REF.")
            else:
                self.prod_result = {"Product_ID": productid, "ProductID_Error_Code": ProductID_Error_Code}
                logging.error(f"Product ID Error {self.prod_result.get("ProductID_Error_Code")}")

            return self.prod_result

        elif xwalk == 'external':
            segment = prod_ref.get('2300SegmentHDHealthCoverage', {})
            try:
                for idx in range(1, 100): # 1 to 99
                    key = f"MemberHealthCoveragePlanCoverageDescription{idx}"
                    value = segment.get(key)
                    if value: # not None, not empty, not ""
                        productid = value
                        break
                self.prod_result = {"Product_ID": productid}
                if not productid or productid.isspace():
                    # self.prod_result = {"Product_ID": productid, "ProductID_Error_Code": "MEORU03501 - Product ID is required when Search Type is Inbound (I)"}
                    self.prod_result = {"Product_ID": productid, "ProductID_Error_Code": "MEORU03501"}
                    logging.error(f"Product ID Error {self.prod_result.get("ProductID_Error_Code")}")
                else:
                    logger.info(f"{member_level} Prod ID derived successfully from HD04.")
            except Exception as e:
                self.prod_result = {"Product_ID": productid, "ProductID_Error_Code": ProductID_Error_Code}
                logging.error(f"Product ID Error {self.prod_result.get("ProductID_Error_Code")} {e}")


            return self.prod_result

class DoNotUseEnrollmentCrosswalk:
    def __init__(self) -> None:
        """
        Initializes the DoNotUseEnrollmentCrosswalk class with logging and exit code utilities.
        """
        self.class_name: str = '{"Class":"DoNotUseEnrollmentCrosswalk", "Method":"Resolve"}'
        self.msglogging: MessageLogging = MessageLogging()
        self.exit_codes: ExitCodesConstant = ExitCodesConstant()
        self.is_class: IndependentSegments = IndependentSegments()
        self.status: str = "Completed"
        self.members_source_details: List[Dict[str, Any]] = []

    def resolve(
        self,
        S3JsonData: Dict[str, Any],
        PriorClassData: List[Any],
        ppln_id: int,
        stg_seq: int
    ) -> List[Dict[str, Any]]:
        """
        Processes enrollment data from S3JsonData and extracts member information.

        Args:
            S3JsonData (Dict[str, Any]): Parsed JSON data from S3.
            PriorClassData (List[Any]): Data from previous pipeline stage.
            ppln_id (int): Pipeline ID.
            stg_seq (int): Stage sequence number.

        Returns:
            List[Dict[str, Any]]: Extracted member records with Rate Package ID.
        """

        self.S3JsonData = S3JsonData
        self.runid = int(PriorClassData[0])
        self.USEENRLXWALK = PriorClassData[1].get('USEENRLXWALK','')
        self.ENRLXWLKHIST = PriorClassData[1].get('ENRLXWLKHIST','')
        self.ENRLXWLKEXCH = PriorClassData[1].get('ENRLXWLKEXCH','')
        self.plancode_output = PriorClassData[1]
        self.ppln_id = int(ppln_id)
        self.stg_seq = int(stg_seq)

        interchange = self.S3JsonData.get('Interchange', {})
        self.transaction = interchange.get('Transactions', [])
        self.isa_senderid = interchange.get('ISASegmentInterchangeControlHeader', {}).get('InterchangeHeaderSenderID', '')

        if not interchange or not self.transaction:
            error_code = self.exit_codes["READ_JSON_FAILURE"]
            self.msglogging.logging_decsn(self.runid, self.ppln_id, self.stg_seq, error_code, self.class_name)
            sys.exit(1)

        try:
            for attribute in self._member_generator(self.transaction):
                full_name = f"{attribute.get('2100ASegmentNM1MemberName', {}).get('MemberNameFirst', '')} {attribute.get('2100ASegmentNM1MemberName', {}).get('MemberNameLast', '')}".strip()
                member_id = attribute.get('2100ASegmentNM1MemberName', {}).get('MemberIdentifierSSN', '').strip()
                record = {"MemberIdentifier": member_id, "Member_Name": full_name}

                member_level = attribute.get("2000SegmentINSMemberDetail", {}).get("MemberDetailIndividualRelationshipCode")
                if member_level == "18":
                    member_level = "Subscriber"
                elif member_level:
                    member_level = "Dependent"

                result_aod = self.is_class._get_as_of_date(attribute.get("2000SegmentDTPMemberLevelDates",{}))
                record.update(result_aod)

                subsidyIndicator= self.is_class.resolve_subsidy_indicator(attribute)
                record.update(subsidyIndicator)

                rate_package_info = self._rate_package(attribute)
                record.update(rate_package_info)

                benefit_package_info = self._benefit_package(attribute)
                record.update(benefit_package_info)

                self.members_source_details.append(record)

            err_cd = self.exit_codes["CROSSREFERENCE_PROCESS_SUCCESS"]
            decsnParams = {**err_cd, 'data': self.members_source_details}
            self.msglogging.logging_decsn(self.runid, self.ppln_id, self.stg_seq, decsnParams, self.class_name)

            self.members_source_details.insert(0, self.plancode_output)
            self.msglogging.logging_stg_update(self.runid, self.ppln_id, self.stg_seq, self.status, self.members_source_details)

            return self.members_source_details

        except Exception as e:
            error_code = self.exit_codes["READ_JSON_FAILURE"]
            self.msglogging.logging_decsn(self.runid, self.ppln_id, self.stg_seq, error_code, self.class_name)
            sys.exit(1)

    def _member_generator(self, transactions: List[Dict[str, Any]]):
        """
        Generator that yields each member from all transactions.

        Args:
            transactions (List[Dict[str, Any]]): List of transaction dictionaries.

        Yields:
            Dict[str, Any]: Member dictionary.
        """
        for txn in transactions:
            for member in txn.get('MemberLevelDetailSegments', []):
                yield member

    def _rate_package(self, references: List[Dict[str, str]]) -> Dict[str, str]:
        """
        Extracts Rate Package ID from references.

        Args:
            references (List[Dict[str, str]]): List of reference dictionaries.

        Returns:
            Dict[str, str]: Rate Package ID info.
        """
        var_rate_package_id = ''
        rate_package_id_num = None
        ref = references.get('2300SegmentREFHealthCoveragePolicyNumber')
        if ref:
            for idx in range(1, 15): # 1 to 15
                key = f"MemberHealthCoverageREFQualifier{idx}"
                value = ref.get(key)
                if value and value == '17': # not None, not empty, not ""
                    rate_package_id_num = 17
                    var_rate_package_id = ref.get(f'MemberHealthCoverageREFIdentification{idx}', '')
                    rate_package_id = {"Rate_Package_ID": var_rate_package_id}
                    break

            if not rate_package_id_num or not var_rate_package_id or var_rate_package_id.isspace():
                rate_package_id = {
                    "Rate_Package_ID": var_rate_package_id,
                    "Rate_Package_ID_Error_Code": "ME00617500 - Rate Package is required"
                }
                logging.error(f"Rate Package ID Error {rate_package_id.get('Rate_Package_ID_Error_Code')}")
            else:
                logger.info("Successfully Rate package code derived from Enrollment cross walk table.")
        else:
            rate_package_id = {
                "Rate_Package_ID": var_rate_package_id,
                "Rate_Package_ID_Error_Code": "References Segment is required"
            }
            logging.error(f"Rate Package ID Error {rate_package_id.get('Rate_Package_ID_Error_Code')}")

        return rate_package_id
    
    def _benefit_package(self, attribute: Dict[str, Any]) -> Dict[str, str]:
        benefit_package_id = ""
        segment = attribute.get('2300SegmentHDHealthCoverage', {})
        try:
            for idx in range(1, 100): # 1 to 99
                key = f"MemberHealthCoveragePlanCoverageDescription{idx}"
                value = segment.get(key)
                if value: # not None, not empty, not ""
                    logger.info("Successfully Benefit package code derived from Enrollment cross walk table.")
                    benefit_package_id = value.strip()
                    break

            if not benefit_package_id:
                raise ValueError("Benefit Package is required")
            result = {
                "Benefit_Package_ID": benefit_package_id,
            }
        except Exception as e:
            result = {
                "Benefit_Package_ID": benefit_package_id,
                "Benefit_Package_ID_Error_Code" : "ME01316503" # Benefit Package is required
            }
        return result
    
class MessageLogging:
    def __init__(self):
        self.pipeline_data = PipelineDataAccess()

    def logging_stg(self, ppln_id, stg_name, stg_seq, status, src_file_path, src_file_name):
        try:
            status_data = self.pipeline_data.create_stage_execution(
                ppln_id=ppln_id,
                date_id=datetime.now().strftime("%Y%m%d"),
                stg_name=stg_name,
                stg_seq=stg_seq,
                status=status,
                triggered_by="LambdaTrigger",
                retry_count=0,
                start_time=datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f"),
                src_file_name=src_file_name,
                src_file_path=src_file_path,
                src_file_chunk_name=src_file_name,
                src_file_chunk_path=src_file_path,
            )['run_id']

            logging.info(f"Inserted record into pipeline_stage_status. Assigned run_id: {status_data}")
            return status_data
        except Exception as e:
            raise ValueError(f'Errror occured while inserting into db {e}')

    def logging_stg_update(self, run_id, ppln_id, stg_seq, status, stgstatusparams):
        try:
            result = self.pipeline_data.update_stage_execution(
                run_id,
                status=status,
                end_time=datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f"),
                src_file_chunk_desc=json.dumps(stgstatusparams)
            )['run_id']

            logging.info(f"Inserted record into pipeline_stage_status. Assigned run_id: {result}")
            return result
        except Exception as e:
            raise ValueError(f'Errror occured while inserting into db {e}')

    def logging_decsn(self, run_id, ppln_id, stg_seq, decsnparams, method_name):
        try:
            self.pipeline_data.create_decision_params(
                run_id=run_id,
                pipeline_id=ppln_id,
                stg_seq=stg_seq,
                method_name=method_name,
                params=decsnparams
            )

            logging.info(f"Inserted record into ppln_stg_decsn_param, Successfully!!!")
            return
        except Exception as e:
            raise ValueError(f'Errror occured while inserting into db {e}')