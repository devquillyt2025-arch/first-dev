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
# log = logging.getlogger(__name__)

class CrossReferenceModule:
    def __init__(self):
        self.config = loadEnvironmentConfig()
        self.msqlogging = MessageLogging()
        self.exit_codes = ExitCodesConstant()
        self.data_access = PipelineDataAccess()
        self.session_manager = DBSessionManager()

    def process(self, run_id, ppln_id, stg_name, stg_seq, s3_path, json_file_name):
        # Retrieve enrollment crosswalk flag from keyword reference table
        self.ppln_id = ppln_id
        self.stg_seq = stg_seq
        self.stg_name = stg_name
        self.FK_CODE_CATG_ID = self.config["FK_CODE_CATG_ID"]
        self.FK_CODE_VALUE_ID = self.config["FK_CODE_VALUE_ID"]
        self.void_flag = self.config["void_flag"]
        self.code_catg_id = self.config["code_catg_id"]
        self.parsed_json = {}
        self.method_name = '{"Class": "CrossReferenceModule", "Method": "process"}'
        self.file_type = None

        # Initialize module with pipeline run identifier
        self.run_id = run_id

        # Retrieve decision parameters for the current pipeline run
        # Fetch decision parameters from control table for the given run
        error_code = ''
        self.error_data = {}
        self.status = "Success"

        try:
            chunk_desc = self.data_access.get_stage_execution(self.run_id)
            raw_json = json.loads(chunk_desc.get('src_file_chunk_desc'))
            self.file_type = raw_json.get("file_type")
        except Exception as e:
            self.error_data = self.exit_codes["READ_JSON_FAILURE"]
            self.run_id = self.msqlogging.logging_stg(self.ppln_id, self.stg_name, self.stg_seq, "Failed", s3_path, json_file_name)
            self.msqlogging.logging_decsn(self.run_id, self.ppln_id, self.stg_seq, self.error_data, self.method_name)
            raise ValueError(f"{self.error_data}")

        if self.file_type is None:
            self.error_data = self.exit_codes["READ_JSON_FAILURE"]
            self.run_id = self.msqlogging.logging_stg(self.ppln_id, self.stg_name, self.stg_seq, "Failed", s3_path, json_file_name)
            self.msqlogging.logging_decsn(self.run_id, self.ppln_id, self.stg_seq, self.error_data, self.method_name)
            raise ValueError(f"{self.error_data}")
        if self.file_type not in ["Historical", "Exchange-Regular"]:
            self.error_data = self.exit_codes["FILE_TYPE_FAILURE"]
            self.run_id = self.msqlogging.logging_stg(self.ppln_id, self.stg_name, self.stg_seq, "Failed", s3_path, json_file_name)
            self.msqlogging.logging_decsn(self.run_id, self.ppln_id, self.stg_seq, self.error_data, self.method_name)
            raise ValueError(f"{self.error_data}")

        interchangesenderid = raw_json.get("interchangeSenderID")
        # logger.info("Extracted 'interchangeSenderID' from JSON field: {interchangesenderid}") # Commented out in new snippet
        logger.info("Extracted 'interchangeSenderID' from JSON field:")
        self.threecharsenderid = None

        if interchangesenderid:
            self.threecharsenderid = interchangesenderid.split("-", 1)[0][:3] 
            if len(self.threecharsenderid) != 3:
                error_code = "NAAEE06513 - Member Business Level 4 value not in BU table."
                logging.error(
                    f"interchangeSenderID is not 3 characters long."
                    f"Assigned error code: {error_code}"
                )
                self.run_id = self.msqlogging.logging_stg(self.ppln_id, self.stg_name, self.stg_seq, "Failed", s3_path, json_file_name)
                self.msqlogging.logging_decsn(self.run_id, self.ppln_id, self.stg_seq, self.error_data, self.method_name)
                sys.exit(1)
            logger.info("Extracted first three characters from interchangeSenderID") # This is a separate log entry
        else:
            error_code = "NAAEE06513 - Member Business Level 4 value not in BU table."
            self.run_id = self.msqlogging.logging_stg(self.ppln_id, self.stg_name, self.stg_seq, "Failed", s3_path, json_file_name)
            self.msqlogging.logging_decsn(self.run_id, self.ppln_id, self.stg_seq, self.error_data, self.method_name)
            logging.error(f"interchangeSenderID- is not 3 characters long. Assigned error code: {error_code}")
            sys.exit(1)

        logger.info("Extracted first three characters from interchangeSenderID:") # Appears again after the if/else block in one snippet

        result_xwalk = self.getEnrlXwalk()
        logger.info(f"result_xwalk:")
        if result_xwalk and len(result_xwalk) > 0:
            plancode = result_xwalk[0].get('plan_code')
            ct_plancode = result_xwalk[0].get('ct_plancode')
            useenrlxwalk = result_xwalk[0].get('useenrlxwalk')
            enrlxwlkhist = result_xwalk[0].get('enrlxwlkhist')
            enrlxwlkech = result_xwalk[0].get('enrlxwlkech')
        else:
            logger.warning("Enrollment crosswalk is None or empty")
            error_code = "CROSSREFFAILED: MISSING VALUE FROM TABLE"
            self.run_id = self.msqlogging.logging_stg(self.ppln_id, self.stg_name, self.stg_seq, "Failed", s3_path, json_file_name)
            self.msqlogging.logging_decsn(self.run_id, self.ppln_id, self.stg_seq, self.error_data, self.method_name)
            logging.error(f"Missing value from BU table: {error_code}")
            # plancode = ct_plancode = useenrlxwalk = enrlxwlkhist = enrlxwlkech = None # Commented out in new snippet

        if plancode is None and len(ct_plancode) == 5:
            error_code = "NAAEE06513 - Member Business Level 4 value not in Membership Configuration Table."
            self.run_id = self.msqlogging.logging_stg(self.ppln_id, self.stg_name, self.stg_seq, "Failed", s3_path, json_file_name)
            self.msqlogging.logging_decsn(self.run_id, self.ppln_id, self.stg_seq, self.error_data, self.method_name)
            logging.error(f"PlanCode- is not in Membership Configuration Table.. Assigned error code: {error_code}")
        
        elif len(plancode) != 5:
            error_code = "NAAEE06513 - Member Business Level 4 value not in BU table."
            self.run_id = self.msqlogging.logging_stg(self.ppln_id, self.stg_name, self.stg_seq, "Failed", s3_path, json_file_name)
            self.msqlogging.logging_decsn(self.run_id, self.ppln_id, self.stg_seq, self.error_data, self.method_name)
            logging.error(f"PlanCode- is not a valid 5 characters long. Assigned error code: {error_code}")
        else:
            logger.info("BLOM Plan code derived successfully.")

        logger.info("Derived user enrollment crosswalk path from reference table:")
        
        plancode = plancode if plancode else ct_plancode
        
        err_cd = self.exit_codes["CROSSREFERENCE_PROCESS_SUCCESS"]
        decsnParams = {"err_cd": err_cd, "data": {"PLANCODE": plancode, "USEENRLXWALK": useenrlxwalk, "ENRLXWLKHIST": enrlxwlkhist, "ENRLXWLKECH": enrlxwlkech}}
        stgdecsnParams = {"PlanCode": plancode, "USEENRLXWALK": useenrlxwalk, "ENRLXWLKHIST": enrlxwlkhist, "ENRLXWLKECH": enrlxwlkech}
            
        logger.info("Successfully appended PlanCode and USEENRLXWALK to the existing JSON payload")
        
        self.run_id = self.msqlogging.logging_stg(self.ppln_id, self.stg_name, self.stg_seq, "In Progress", s3_path, json_file_name)
        self.msqlogging.logging_decsn(self.run_id, self.ppln_id, self.stg_seq, decsnParams, self.method_name)
        
        logger.info("result_xwalk")
        return self.run_id, stgdecsnParams, self.file_type

    def getEnrlXwalk(self):
        # Retrieve enrollment crosswalk flag from keyword reference table
        read_query = f"""
                SELECT DISTINCT TRIM(bus_level_4_id) AS plan_code,
                (
                SELECT TRIM(code_value)
                FROM reference.code_translation
                WHERE TRIM(code_catg_id) = '{self.code_catg_id}'
                AND TRIM(external_cd_value) = '{self.threecharsenderid}'
                ) AS ct_plancode,
                TRIM(SUBSTR(INTERNAL_KWD_DESC,180,1)) AS USEENRLXWALK,
                TRIM(SUBSTR(INTERNAL_KWD_DESC,190,1)) AS ENRLXWLKECH,
                TRIM(SUBSTR(INTERNAL_KWD_DESC,191,1)) AS ENRLXWLKHIST
                FROM reference.reference_keyword
                WHERE TRIM(CODE_CATG_ID) = '{self.FK_CODE_CATG_ID}'
                    AND TRIM(CODE_VALUE_ID) = '{self.FK_CODE_VALUE_ID}'
                    AND TRIM(void_flag) = '{self.void_flag}'
                    AND TRIM(bus_level_4_id) IN (
                        SELECT trim(code_value_id)
                        FROM reference.code_translation
                        WHERE TRIM(code_catg_id) = '{self.code_catg_id}'
                            AND trim(external_cd_value) = '{self.threecharsenderid}'
                );
            """

        with self.session_manager.session() as session:
            useenrlxwalk = session.execute(text(read_query)).mappings().all()
        
        if not useenrlxwalk:
            return None
        return useenrlxwalk

class EnrollmentSourceProductResolver:
    """
    Resolves the source of enrollment data based on pipeline metadata and reference mappings.
    Determines whether to use ISA Sender ID or external crosswalk values for member source identification.
    """
    
    def __init__(self):
        """
        Initializes the resolver with a specific run ID and sets up required dependencies.
        """
        self.method_name = {"Class": "EnrollmentSourceResolver", "Method": "resolve"}
        self.msqlogging = MessageLogging()
        self.exit_codes = ExitCodesConstant()

    def resolve(self, S3JsonData, PriorClassData, ppln_id, stg_seq):
        """
        Main method to resolve enrollment source based on pipeline metadata and reference keyword lookup.
        """
        self.runid = int(PriorClassData[0])
        self.S3JsonData = S3JsonData
        self.USEENRLXWALK = PriorClassData[1].get('USEENRLXWALK', '')
        self.ENRLXWLKHIST = PriorClassData[1].get('ENRLXWLKHIST', '')
        self.ENRLXWLKECH = PriorClassData[1].get('ENRLXWLKECH', '')
        self.file_type = PriorClassData[2]
        self.plancode_output = PriorClassData[1]
        self.ppln_id = int(ppln_id)
        self.stg_seq = int(stg_seq)
        error_code = {} 
        
        if self.parsed_json.get('Interchange'):
            self.transanction = self.parsed_json.get('Interchange', {}).get('Transactions', [])
            self.isa_senderid = self.parsed_json.get('Interchange', {}).get('ISA', {}).get('InterchangeSenderID', '')
        else:
            error_code = self.exit_codes["READ_JSON_FAILURE"]
            self.msglogging.logging_decsn(self.runid,self.ppln_id,self.stg_seq,error_code,self.method_name)
            sys.exit(1)

        if not self.transanction:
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
            error_code = 'MEORU00300 - Enrollment Crosswalk record not found'
            self.msglogging.logging_decsn(self.runid,self.ppln_id,self.stg_seq,error_code,self.method_name)
            raise ValueError(f"{error_code}")

        return output

    def _loop_2000_details(self, XWlak):
        """
        Iterates through member transactions to extract source identifiers based on the crosswalk flag.
        """
        self.isa_members_source_details = []
        record = {}
        result = None
        subsidyIndicator = {}
        self.status = "Success"
        member_level = None

        for members in self.transanction:
            for attribute in members.get('Members', []):

                member_level = attribute.get("INS", {}).get("MemberIndicator")
                if member_level == "18":
                    member_level = "Subscriber"
                elif member_level:
                    member_level = "Dependent"

                full_name = f"{attribute.get('Name', {}).get('FirstName', '')} {attribute.get('Name', {}).get('LastName', '')}".strip() or \
                f"{attribute.get('Name', {}).get('MemberNameFirst', '')} {attribute.get('Name', {}).get('MemberNameLast', '')}".strip()
                member_id = attribute.get('Name', {}).get('MemberIdentifier', '').strip()

                record = {"MemberIdentifier":member_id, "Member_Name": full_name}

                result_aod = self._get_as_of_date(attribute.get("MemberDates",[]))
                record.update(result_aod)

                subsidyIndicator= self.resolve_subsidy_indicator(attribute.get("AdditionalReportingCategories", []))
                record.update(subsidyIndicator)

                if XWlak == 'isa':

                    #Resolving the Source ID for each number
                    source_result = self._get_source_id(self.isa_senderid,XWlak)
                    record.update(source_result)

                    #Resolving the Product ID for each member
                    prod_result = self._get_product_id(attribute.get('HealthCoverageDetails',[]),XWlak,member_level)
                    record.update(prod_result)

                    self.isa_members_source_details.append(record)

                elif XWlak == 'external':

                    #Resolving the Source ID for each member
                    result_source = self._get_source_id(attribute,XWlak)
                    record.update(result_source)

                    #Resolving the Product ID for each member
                    result_prod = self._get_product_id(attribute.get('HealthCoverageDetails',[]),XWlak,member_level)
                    record.update(result_prod)

                    #Appending each member record with all details
                    self.isa_members_source_details.append(record)

            #Writing all members records into the db table

            err_cd = self.exit_codes["CROSSREFERENCE_PROCESS_SUCCESS"]
            decsnParams = {**err_cd, 'data': self.isa_members_source_details}

            self.msglogging.logging_decsn(self.runid,self.ppln_id,self.stg_seq,decsnParams,self.method_name)
            self.isa_members_source_details.insert(0,self.plancode_output)
            self.msglogging.logging_stg_update(self.runid,self.ppln_id,self.stg_seq,self.status,self.isa_members_source_details)

        # logging.info(f'{result} successful: {self.isa_members_source_details}')
        return self.isa_members_source_details

    def _get_as_of_date(self,dateseg):
        self.result_aod = {}
        date = None
        date_format =None

        if dateseg:
            key_map = {
                "356": "Effective_Date",
                "303": "Maintenance_Effective_Date",
                "357": "End_Date"
            }

            # Find first matching segment in priority order
            segment_pair = next(
                ((seg, name) for code, name in key_map.items()
                for seg in dateseg if seg.get("MemberDateQualifier") == code),
                None
            )

            # Only update once using the first match
            if segment_pair:
                seg, name = segment_pair
                date = seg["MemberDateValue"].strip() if isinstance(seg["MemberDateValue"], str) else seg["MemberDateValue"]
                date_format = seg["MemberDateFormatQualifier"]
                is_valid = (date_format == "D8" and len(date) == 8) or (date_format == "RD8" and len(date) == 17)

                if is_valid:
                    self.result_aod = {
                        "As_of_Date": date
                    }

                    logger.info(f"AS of Date derived from 2000 loop {seg['MemberDateQualifier']} date section.")
                else :
                    self.result_aod = {
                        "As_of_Date": date,
                        "As_of_Date_Error_Code": "MERORU00505 - As of Date is invalid"
                    }
            else:
                self.result_aod = {"As_of_Date":date,"As_of_Date_Error_Code":"MEHPI01525 - Date loop is required to read the Enrollment Crosswalk table"}
                logging.error(f"{self.result_aod.get('As_of_Date_Error_Code')}")

        return self.result_aod

    def _get_source_id(self,source_ref,xwalk):
        self.source_result = {}
        groupid = None
        divisionid = None
        source_id = None

        #Resolving Source ID using XWalk Path
        if xwalk == 'isa':
            if source_ref:
                self.source_result = {"Source_id": source_ref}
                logger.info("Source ID derived successfully from ISA06.")
            else:
                self.source_result = {"Source_id": source_ref, "SourceID_Error_Code": "MEORU00300 - Enrollment Crosswalk record not found"}
                logging.error(f"{self.source_result.get('SourceID_Error_Code')}")

            return self.source_result

        elif xwalk == "external":
            for ref in source_ref.get('MemberReferences', []):
                if ref.get('MemberReferenceQualifier', None) == '1L':
                    groupid = ref.get('MemberIdentifier', None)
                elif ref.get('MemberReferenceQualifier', None) == 'DX':
                    divisionid = ref.get('MemberIdentifier', None)

            #Deriving Source ID withby using above steps input
            if groupid:
                source_id = groupid + divisionid if divisionid else groupid
                self.source_result = {"Source_id": source_id}
                logger.info("Source ID derived successfully from 2000 loop REF.")
            else:
                self.source_result = {"Source_id": groupid, "SourceID_Error_Code": "MEORU02501 - Source ID is required when Search Type is Inbound (I)"}
                logging.error(f"{self.source_result.get('SourceID_Error_Code')}")

            return self.source_result

    def _get_product_id(self,prod_ref,xwalk,member_level):
        self.prod_result = {}
        productid = None
        ProductID_Error_Code = {
                        "Subscriber": "MEHPI01525 - Subscriber 2300 loop is required to read the Enrollment Crosswalk table",
                        "Dependent": "MEHPI01526 - Dependent 2300 loop is required to read the Enrollment Crosswalk table"
                    }.get(member_level, "Subscriber")

        #Resolving Product ID based on XWalk Path
        if xwalk == 'isa':
            if prod_ref:
                if prod_ref[0].get('HealthCoverageReferences',{}):
                    for ref in prod_ref[0].get('HealthCoverageReferences',{}):
                        if ref.get('HealthCoverageReferenceQualifier') == 'CE':
                            self.prod_result = {"Product_ID": ref.get('HealthCoverageIdentifier')}
                            productid = ref.get('HealthCoverageIdentifier')
                    if not productid or productid.isspace():
                        self.prod_result = {"Product_ID": productid, "ProductID_Error_Code": "ME0RU03501 - Product ID is required when Search Type is Inbound (I)"}
                        logging.error(f"Product ID Error {self.prod_result.get('ProductID_Error_Code')}")
                    else:
                        logger.info(f"{member_level} Prod ID derived successfully from 2300 loop REF.")
                else:
                    self.prod_result = {"Product_ID": productid, "ProductID_Error_Code": ProductID_Error_Code}
                    logging.error(f"Product ID Error {self.prod_result.get('ProductID_Error_Code')}")
            else:
                self.prod_result = {"Product_ID": productid, "ProductID_Error_Code": ProductID_Error_Code}
                logging.error(f"Product ID Error {self.prod_result.get('ProductID_Error_Code')}")

            return self.prod_result
        
        elif xwalk == 'external':
            try:
                productid = prod_ref[0]["InsuranceTypeCode"]
                self.prod_result = {"Product_ID": productid}
                if not productid or productid.isspace():
                    self.prod_result = {"Product_ID": productid, "ProductID_Error_Code": "ME0RU03501 - Product ID is required when Search Type is Inbound (I)"}
                    logging.error(f"Product ID Error {self.prod_result.get('ProductID_Error_Code')}")
                else:
                    logger.info(f"{member_level} Prod ID derived successfully from HD04.")
            except Exception as e:
                self.prod_result = {"Product_ID": productid, "ProductID_Error_Code": ProductID_Error_Code}
                logging.error(f"Product ID Error {self.prod_result.get('ProductID_Error_Code')} {e}")

            return self.prod_result

    def resolve_subsidy_indicator(self, S3JsonData):
        # Resolves the Subsidy Indicator from Members' AdditionalReportingCategories array.
        indicator = 'N'
        error_code = {}

        if not S3JsonData:
            error_code = "NA"
            return {
                "SubsidyIndicator": indicator,
                "SubsidyIndicator_Error_Code": error_code
            }
        try:
            cat = S3JsonData.get("MemberReportingCategories", {})
            rc = cat.get("ReportingCategory", {})
            rc_ref = cat.get("ReportingCategoryReference", {})
            amount = 0.0

            if (rc.get("EntityIdentifierCode") == "75" and
                rc.get("PremiumPayerName") == "APTC AMT" and
                rc_ref.get("RefernceIdentificationQualifier") == "9V"):
                amount_str = rc_ref.get("RefernceIdentificationIdentifier", "0")
                try:
                    amount = float(amount_str)
                except Exception:
                    amount = 0.0
            
            if amount > 0:
                indicator = "Y"
            
            log_entry = {
                "SubsidyIndicator" : indicator
            }
        except Exception as e:
            error_code["SubsidyIndicator_Error_Code"] = f"NA"
            logging.error(error_code["SubsidyIndicator_Error_Code"], exc_info=True)
            indicator="N"
            log_entry ={
                "SubsidyIndicator" : indicator,
                "SubsidyIndicator_Error_Code": error_code.get("SubsidyIndicator_Error_Code", "")
            }

        logger.info("Subsidy indicator derived successfully.")#we don't have negative scenario for this
        return log_entry

class DoNotUseEnrollmentCrosswalk:
    def __init__(self):
        """
        Initializes the DoNotUseEnrollmentCrosswalk class with logging and exit code utilities.
        """
        self.class_name: str = '{"Class":"DoNotUseEnrollmentCrosswalk", "Method":"Resolve"}'
        self.msglogging: MessageLogging = MessageLogging()
        self.exit_codes: ExitCodesConstant = ExitCodesConstant()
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
        self.transanction = interchange.get('Transactions', [])
        self.isa_senderid = interchange.get('ISA', {}).get('InterchangeSenderID', '')

        if not interchange or not self.transanction:
            error_code = self.exit_codes["READ_JSON_FAILURE"]
            self.msglogging.logging_decsn(self.runid, self.ppln_id, self.stg_seq, error_code, self.class_name)
            sys.exit(1)

        try:
            for attribute in self._member_generator(self.transanction):
                full_name = (
                    f"{attribute.get('Name', {}).get('FirstName', '')} {attribute.get('Name', {}).get('LastName', '')}".strip()
                    or f"{attribute.get('Name', {}).get('MemberNameFirst', '')} {attribute.get('Name', {}).get('MemberNameLast', '')}".strip()
                )
                member_id = attribute.get('Name', {}).get('MemberIdentifier', '').strip()
                record = {"MemberIdentifier": member_id, "Member_Name": full_name}

                member_level = attribute.get("INS", {}).get("MemberIndicator", "")
                if member_level == "18":
                    member_level = "Subscriber"
                elif member_level:
                    member_level = "Dependent"

                references = attribute.get('HealthCoverageDetails', [{}])[0].get('HealthCoverageReferences', [])
                rate_package_info = self._rate_package(references)
                record.update(rate_package_info)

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
            for member in txn.get('Members', []):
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
        if references:
            for ref in references:
                if ref.get('HealthCoverageReferenceQualifier') == '17':
                    rate_package_id_num = 17
                    var_rate_package_id = ref.get('HealthCoverageIdentifier', '')
                    rate_package_id = {"Rate_Package_ID": var_rate_package_id}
            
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
            logging.error(f"Product ID Error {rate_package_id.get('Rate_Package_ID_Error_Code')}")

        return rate_package_id
    

    def ContractDetails(self):
        pass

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



# if __name__ == '__main__':
#     prior_lambda_run_id = int(input())
#     cls = CrossReferenceModule(prior_lambda_run_id)
#     prior_result = cls.process()
#     # print(prior_result)
#     enrl = EnrollmentSourceProductResolver(prior_lambda_run_id,prior_result)
#     enrl.resolve()

# if __name__ == "__main__":
#     # Sample JSON matching your specification
#     test_json = {
#         "Interchange": {
#             "Transactions": [
#                 {
#                     "Members": [
#                         {
#                             "AdditionalReportingCategories": [
#                                 {
#                                     "MemberReportingCategories": {
#                                         "AssignedLineNumber": "1",
#                                         "ReportingCategory": {
#                                             "EntityIdentifierCode": "75",
#                                             "PremiumPayerName": "APTC AMT"
#                                         },
#                                         "ReportingCategoryReference": {
#                                             "RefernceIdentificationQualifier": "9V",
#                                             "RefernceIdentificationIdentifier": "abc"
#                                         }
#                                     }
#                                 },
#                                 {
#                                     "MemberReportingCategories": {
#                                         "AssignedLineNumber": "2",
#                                         "ReportingCategory": {
#                                             "EntityIdentifierCode": "75",
#                                             "PremiumPayerName": "APTC AMT"
#                                         },
#                                         "ReportingCategoryReference": {
#                                             "RefernceIdentificationQualifier": "9V",
#                                             "RefernceIdentificationIdentifier": "10"
#                                         }
#                                     }
#                                 }
#                             ]
#                         }
#                     ]
#                 }
#             ]
#         }
#     }
#
#     run_id = 101
#     ppln_id = 3
#     stg_seq = 2
#     resolver = EnrollmentSourceProductResolver()
#     result = resolver.resolve_subsidy_indicator(test_json, run_id, ppln_id, stg_seq)
#
#     print(f"Subsidy Indicator result: {result}")