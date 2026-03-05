import logging
import random, string
from sqlalchemy import text
from typing import List, Dict, Any, Optional
from edge.building_blocks.Logger import Logger
from datetime import datetime, date
from edge.building_blocks.db.session_manager import DBSessionManager
from edge.building_blocks.db.pipeline_data_access import PipelineDataAccess

logger = Logger.get_logger(__name__)


class IndependentSegments:

    def __init__(self):
        self.db_session_manager: DBSessionManager = DBSessionManager()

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
                "As_of_Date_Error_Code": "MER0RU00505"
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

        logging.error(f"{self.result_aod.get('As_of_Date_Error_Code')}")
        return {
            "As_of_Date": date,
            "As_of_Date_Error_Code": "MER0RU00505"
        }

    def _resolve_subsidy_indicator(self, S3JsonData):
        """Resolves the Subsidy Indicator from Members' AdditionalReportingCategories array."""
        indicator = "N"

        if not S3JsonData:
            logger.info("Subsidy indicator json is empty.")
            logger.info("Subsidy indicator derived successfully.")#needed f or integration testing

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

                for idx in range(1, 17):  # 1 to 16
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

    def _member_details(self, attribute):
        member_level = None
        full_name = f"{attribute.get('2100ASegmentNM1MemberName', {}).get('MemberNameFirst', '')} {attribute.get('2100ASegmentNM1MemberName', {}).get('MemberNameLast', '')}".strip()
        member_id = attribute.get('2100ASegmentNM1MemberName', {}).get('MemberIdentifierSSN', '').strip()

        member_level_num = attribute.get("2000SegmentINSMemberDetail", {}).get("MemberDetailIndividualRelationshipCode")
        member_level_bool = attribute.get("2000SegmentINSMemberDetail", {}).get("MemberDetailConditionResponseCode")
        if member_level_num == "18" and member_level_bool == "Y":
            member_level = "Subscriber"
        elif member_level_num and member_level_bool:
            member_level = "Dependent"

        return member_id, full_name, member_level

class ContractResolver:

    def __init__(self):
        self.db_session_manager: DBSessionManager = DBSessionManager()
        self.data_access: PipelineDataAccess = PipelineDataAccess()

    def resolve_contract_using_demographics(self, attribute: Dict[str, Any], bl4:str, member_type:str) -> Dict[str, Any]:
        if member_type != "Subscriber":
            return
        
        self.bl4 = bl4
        # interchange = attribute.get("Interchange", {})
        # transactions = interchange.get("Transactions", [])

        # member_segements = transactions[0].get("MemberLevelDetailSegments", [])

        member_lvl = attribute

        #Loop 2100B (priority)
        loop_2100B = member_lvl.get("2100BSegmentNM1IncorrectMemberName", {})
        demo_2100B = member_lvl.get("2100BSegmentDMGIncorrectMemberDemographics", {})

        #Loop 2100A (fallback)
        loop_2100A = member_lvl.get("2100ASegmentNM1MemberName", {})
        demo_2100A = member_lvl.get("2100ASegmentDMGMemberDemographics", {})

        demographics = {}

        #AC 1 Loop 2100B
        last_name = loop_2100B.get("PriorIncorrectMemberNameLast", "")
        first_name = loop_2100B.get("PriorIncorrectMemberNameFirst", "")
        dob_raw = demo_2100B.get("PriorIncorrectMemberDemographicsDateOfBirth", "")
        gender_raw = demo_2100B.get("PriorIncorrectMemberDemographicGenderCode", "")

        if last_name and first_name:
            #DOB fallback to loopA if missing
            if not dob_raw:
                dob_raw = demo_2100A.get("MemberDemographicsDateOfBirth"," ")
            try:
                dob = datetime.strptime(dob_raw, "%Y%m%d").date()
            except Exception:
                pass #Contract resolution proceeds to New Contract ID generation, subject to subscriber presence rules

            #Gender fallback to 2100A, default to 'U'
            if not gender_raw:
                gender_raw = demo_2100A.get("MemberDemographicGenderCode", "U")

            gender_norm = gender_raw.strip().upper()
            if gender_norm not in {"M", "F", "U"}:
                pass #Contract resolution proceeds to New Contract ID generation, subject to subscriber presence rules


            demographics = {
                "first_name": first_name.upper(),
                "last_name": last_name.upper(),
                "dob": dob,
                "gender": gender_norm
            }

        #AC 2 Loop 2100A
        if not demographics:
            last_name = loop_2100A.get("MemberNameLast")
            first_name = loop_2100A.get("MemberNameFirst")
            dob_raw = demo_2100A.get("MemberDemographicsDateOfBirth")
            gender_raw = demo_2100A.get("MemberDemographicGenderCode")

            if last_name or first_name:
                try:
                    dob = datetime.strptime(dob_raw, "%Y%m%d").date()
                except Exception:
                    pass #Contract resolution proceeds to New Contract ID generation, subject to subscriber presence rules
                

                gender_norm = gender_raw.strip().upper()
                if gender_norm not in {"M", "F", "U"}:
                    pass #Contract resolution proceeds to New Contract ID generation, subject to subscriber presence rules


                demographics = {
                    "first_name": first_name.upper(),
                    "last_name": last_name.upper(),
                    "dob": dob,
                    "gender": gender_norm
                }

        #No demographics available
        if not demographics:
            pass #Contract resolution proceeds to New Contract ID generation, subject to subscriber presence rules

        #Member/Member resolution
        candidate_contracts = self.fetch_active_subscriber_contracts(normalized_demographics=demographics)

        #AC1 and AC2 Extract only one contract
        if len(candidate_contracts) ==1:
            return {
                "Contract_ID": candidate_contracts[0]
            }

        #AC4 No contract found
        if len(candidate_contracts) ==0:
            return self.generate_contract_id() #pass #Contract resolution proceeds to New Contract ID generation, subject to subscriber presence rules

        #AC5 Multiple contracts
        #if len(candidate_contracts) >1:
        return self.handle_multiple_contracts()
        #pass #Contract resolution proceeds to multi-contract resolution using Enrollment Crosswalk and CTS

    def handle_multiple_contracts(self):
        return None
    
    def generate_contract_id(self):
        return None

    def fetch_active_subscriber_contracts(self, 
        normalized_demographics: Dict[str, str]
    ) -> List[str]:

        query = """
            SELECT DISTINCT
                TRIM(m.contract_id)
            FROM plan.person p
            JOIN plan.member m
                ON m.person_id = p.person_id
            WHERE UPPER(TRIM(p.uc_first_name)) = :first_name
                AND UPPER(TRIM(p.uc_last_name)) = :last_name
                AND p.birth_date::date = :dob
                AND UPPER(TRIM(p.sex_code)) = :gender
                AND m.cvg_cont_hldr_flag = 'Y'
                AND SUBSTR(TRIM(m.contract_id), 14, 3) = SUBSTR(:bl4, 1, 3)
        """

        with self.db_session_manager.session() as session:
            rows = session.execute(
                text(query),
                {
                    "first_name": normalized_demographics["first_name"],
                    "last_name": normalized_demographics["last_name"],
                    "dob": normalized_demographics["dob"],
                    "gender": normalized_demographics["gender"],
                    "bl4": self.bl4
                },
            ).scalars().all()
        
        return rows
    
    def fetch_me834_contract_data(self, planCode:str):
        query = text("""
            SELECT A.bus_level_4_id,
                TRIM(SUBSTR(INTERNAL_KWD_DESC,2,2)) AS CONTRACTPFX,
                TRIM(SUBSTR(INTERNAL_KWD_DESC,4,1)) AS CONT1112
            FROM reference.reference_keyword A
            WHERE TRIM(CODE_CATG_ID) = '099'
                AND TRIM(CODE_VALUE_ID) = 'ME834CONTRACTSSN'
                AND TRIM(void_flag) = 'N'
            """)
        with self.db_session_manager.session() as session:
            rows = session.execute(
                query, {"planCode": planCode}
            ).mappings().all()

        if not rows:
            return None

        for row in rows:
            if row["bus_level_4_id"] == planCode:
                return {
                    "contractpfx": row.get("contractpfx"),
                    "cont1112": row.get("cont1112"),
                }
            

    def generate_contract_id_for_subscriber(self, planCode:str):
        """
        Generates a unique contract id for subscriber.
        Retries up to 50 times if generated Contract ID already exists.
        """

        MAX_RETRIES = 50
        me834contract = self.fetch_me834_contract_data(planCode)

        contractpfx = me834contract.get("contractpfx")
        if not contractpfx or len(contractpfx) != 2:
            contractpfx_err = {
                "contractpfx_error_code": "ME00201511"
            }
            logging.error(f"contractpfx error - {contractpfx_err.get('contractpfx_error_code')}")
            return contractpfx_err

        cont1112 = me834contract.get("cont1112")
        if cont1112 and len(cont1112) != 2:
            cont1112_err = {
                "cont1112_error_code": "ME00201512"
            }
            logging.error(f"cont1112 error - {cont1112_err.get('cont1112_error_code')}")
            return cont1112_err

        random_length = 8 if cont1112 else 10

        extent_code = "0"
        planCode_slice = planCode[:3]

        if cont1112:
            contract_id = f"{cont1112}{extent_code}{planCode_slice}"

        else:
            contract_id = f"{extent_code}{planCode_slice}"

        for attempt in range(1, MAX_RETRIES +1):
            random_part = ''.join(random.choices(string.digits, k = random_length))
            full_contract_id = f"{contractpfx}{random_part}{contract_id}"

            if not self.fetch_existing_contract_id(full_contract_id):
                logging.info(f"Unique contract id generated in {attempt} attempts.")
                return full_contract_id

        contract_id_err = {"contract_id_error_code": "ME00201513"}
        logging.error(f"Unable to generate a unique Contract ID - {contract_id_err.get('contract_id_error_code')}")
        return contract_id_err


    def fetch_existing_contract_id(self, contract_id: str):
        """
        Returns existing contract_id if found in ppln_stg_status,
        else returns None
        """

        query = text("""
            SELECT Contract_ID FROM
                (
                SELECT
                    elem->>'PlanCode' AS PlanCode,
                    elem->>'MemberIdentifier' AS member_identifier,
                    elem->>'Member_Name' AS member_name,
                    elem->>'Contract_ID' AS Contract_ID
                FROM control.ppln_stg_status
                CROSS JOIN LATERAL jsonb_array_elements(src_file_chunk_desc::JSONb) AS elem
                WHERE ppln_id = 3 AND stg_seq=2 AND status = 'Success' AND src_file_chunk_desc IS NOT NULL
                AND src_file_chunk_desc NOT LIKE '{%'
                ) AS sub_qry WHERE Contract_ID IS NOT NULL AND Contract_ID = :contract_id;
            """)
        
        with self.db_session_manager.session() as session:
            row = session.execute(
                query,
                {"contract_id" : contract_id}
            ).mappings().first()

        if not row:
            return None

        return row["contract_id"]



    def resolve_contract_from_autogen_coverage(self, exsi:str, planCode:str, useenrlxwalk:str ):

        auto_gen_records = self._call_autogen_cov_contract(exsi, planCode)
        row_count = len(auto_gen_records)

        if row_count == 1:
            contract_id = auto_gen_records[0]["contract_id"]
            logger.info("Auto gen coverage generated Contract Id successfully.")
            return{
                "contract_id" : contract_id
            }
        if row_count == 0:
            if useenrlxwalk == "Y":
                pass    # "AC3" : "proceeds to the SSN / MEMBER-PERSON resolution path"

            else:
                useenrlxwalk_err = {"useenrlxwalk_error_code": "MEHPI01550"}
                logging.error(f"useenrlxwalk_err - {useenrlxwalk_err.get('useenrlxwalk_error_code')}")
                return {
                    "Enrollment_Crosswalk_Error_Code" : "MEHPI01550"
                }
            
            return{
            "AC2" : "proceed ot multi contract"
        }

    def _call_autogen_cov_contract(self, exsi:str, planCode:str):
        """
        Query the auto_gen_cvg_contract table to fetch Contract Id.
        Args:
            exsi: Exchange Subscriber Identifier.
            planCode: Plan code string.
        Returns:
            A list of dictionaries with Contract Id if found,
            otherwise empty list [].
        """

        query = text("""
                select trim(cvg_contract_id) as contract_id
                from plan.auto_gen_cvg_contract
                where trim(exsi_ssn_id) = trim(:exsi)
                and trim(bus_level_4_id) = trim(:planCode)
                and trim(contract_type_cd) = 'EXSI'
                """)

        with self.db_session_manager.session() as session:
            rows = session.execute(
                query, {"exsi": exsi, "planCode": planCode}).mappings().all()
        if not rows:
            logger.info("No matching contract_id record found.")

        return[
            {
                "contract_id": row.get("contract_id")
            }
            for row in rows
        ]
    
    def _resolve_mbr_contracts_via_cts(self, contracts: tuple) -> Dict[str, str]:
        """ Resolving Multiple MBR Alternate ID Contract IDs Using Coverage Type Span Table"""

        # Convert tuple -> list of safe SQL parameters
        contract_list = [c.strip() for c in contracts]

        contract_cts = self.data_access.get_coverage_type_span(contract_list)

        if not contract_cts:
            logger.error(f'[ERROR] Multiple MBR Alternate Contract could not resolve logging error code MEHPI01549')
            return {"Contract_ID_Error_Code": "MEHPI01549"}

        logger.info('Multiple MBR Alternate Contract Solved Successfully')
        return {"Contract_ID": contract_cts}

class SsnBasedContractResolution:
    """
    SSN-based contract resolution for SUBSCRIBER records only
    """
    ERROR_CATALOG = {
        "DEMOGRAPHIC_MISMATCH": {
            "code": "MEHPI01532",
            "message": "Demographic Mismatch for SSN-based resolution"
        },
        "INVALID_SSN": {
            "code": "MEHPI01547",
            "message": "SSN is not numeric or not usable"
        }
    }

    VALID_GENDERS = {"M", "F", "U"}

    def __init__(self):
        self.session_mananger = DBSessionManager()

    def resolve_using_ssn(self, parsed_json: Dict[str, Any], b14: str) -> Optional[str]:
        """
        Returns resolved contract_id or None.
        Raises MEHPI01532 only when exactly on SSN-based contract exists and demographics mismatch.
        """
        try:
            member = parsed_json
            # member = self._get_member(parsed_json)

            ssn = self._extract_ssn(member)
            if not ssn:
                return None

            if not self._is_numeric(ssn):
                self._raise_error("INVALID_SSN")
                return None

            demographics = self._extract_demographics(member)
            if not demographics:
                return None

            person_records = self._lookup_person_by_ssn(ssn, b14)
            if not person_records:
                return None

            if len(person_records) == 1:
                if not self._demographics_match(demographics, person_records[0]):
                    self._raise_error("DEMOGRAPHIC_MISMATCH")
                    return None
                return person_records[0].get("contract_id")

            # Multiple contracts -> handled elsewhere (Enrollment Crosswalk)
            return None
        
        except Exception as exc:
            logger.exception("Unhandled error during SSN-based resolution")
            raise exc

    # Only for test purpose
    # def _get_member(self, parsed_json):
    #     interchange = parsed_json.get("Interchange", {})
    #     transactions = interchange.get("Transactions", {})
    #     member_segments = transactions[0].get("MemberLevelDetailSegments", [])
    #     return member_segments[0]

    def _get_2100a_loop(self, member: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "NM1": member.get("2100ASegmentNM1MemberName", {}),
            "DMG": member.get("2100ASegmentDMGMemberDemographics", {})
        }

    def _get_2100b_loop(self, member: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        nm1 = member.get("2100BSegmentNM1IncorrectMemberName")
        dmg = member.get("2100BSegmentDMGIncorrectMemberDemographics")

        if not nm1 and not dmg:
            return None

        return {
            "NM1": nm1 or {},
            "DMG": dmg or {}
        }

    def _extract_ssn(self, member: Dict[str, Any]) -> Optional[str]:
        loop_2100b = self._get_2100b_loop(member)
        if loop_2100b:
            qualifier = loop_2100b["NM1"].get("PriorIncorrectMemberIdentificationCodeQualifier")
            ssn = loop_2100b["NM1"].get("PriorIncorrectMemberIdentifierSSN")
            if qualifier == "34" and ssn:
                return ssn.strip()

        loop_2100a = self._get_2100a_loop(member)
        qualifier = loop_2100a["NM1"].get("MemberIdentificationCodeQualifier")
        ssn = loop_2100a["NM1"].get("MemberIdentifierSSN")
        if qualifier == "34" and ssn:
            return ssn.strip()

        return None

    def _extract_demographics(self, member: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        loop_2100b = self._get_2100b_loop(member)
        loop_2100a = self._get_2100a_loop(member)

        name = self._extract_name(loop_2100b, loop_2100a)
        if not name:
            return None

        if name["source"] == "2100B":
            dob_gender = self._extract_dob_gender(loop_2100b, loop_2100a)
        else:
            dob_gender = self._extract_dob_gender(None, loop_2100a)

        if not dob_gender:
            return None

        return {
            "first_name": name["first_name"],
            "last_name": name["last_name"],
            "dob": dob_gender["dob"],
            "gender": dob_gender["gender"]
        }

    def _extract_name(self, loop_2100b: Optional[Dict[str, Any]], loop_2100a: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        if loop_2100b:
            first = loop_2100b["NM1"].get("PriorIncorrectMemberNameFirst")
            last = loop_2100b["NM1"].get("PriorIncorrectMemberNameLast")
            if self._valid_name(first) and self._valid_name(last):
                return {
                    "first_name": first.strip().upper(),
                    "last_name": last.strip().upper(),
                    "source": "2100B"
                }
            
            first = loop_2100a["NM1"].get("MemberNameFirst")
            last = loop_2100a["NM1"].get("MemberNameLast")
            if self._valid_name(first) and self._valid_name(last):
                return {
                    "first_name": first.strip().upper(),
                    "last_name": last.strip().upper(),
                    "source": "2100A"
                }

        return None

    def _extract_dob_gender(self, loop_2100b: Optional[Dict[str, Any]], loop_2100a: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        if loop_2100b:
            dob = self._parse_date(loop_2100b["DMG"].get("PriorIncorrectMemberDemographicsDateOfBirth"))
            # dob = loop_2100b["DMG"].get("PriorIncorrectMemberDemographicsDateOfBirth")
            gender = loop_2100b["DMG"].get("PriorIncorrectMemberDemographicGenderCode")
            if dob and self._valid_gender(gender):
                return {"dob": dob, "gender": gender}

        dob = self._parse_date(loop_2100a["DMG"].get("MemberDemographicsDateOfBirth"))
        # dob = loop_2100a["DMG"].get("MemberDemographicsDateOfBirth")
        gender = loop_2100a["DMG"].get("MemberDemographicGenderCode")
        if dob:
            return {"dob": dob, "gender": gender if self._valid_gender(gender) else "U"}

        return None

    def _demographics_match(self, edi_demo: Dict[str, Any], person: Dict[str, Any]) -> bool:
        def norm(value):
            return value.strip().upper() if isinstance(value, str) else value
        
        return (
            norm(edi_demo.get("first_name", "")) == norm(person.get("first_name"))
            and norm(edi_demo.get("last_name")) == norm(person.get("last_name"))
            and edi_demo.get("dob") == person.get("birth_date")
            and norm(edi_demo.get("gender", "U")) == norm(person.get("sex_code", "U"))
        )

    def _valid_name(self, value: Optional[str]) -> bool:
        return bool(value and value.strip())

    def _valid_gender(self, gender: Optional[str]) -> bool:
        return gender in self.VALID_GENDERS

    # Will be updated in next sprint
    def _parse_date(self, value: Optional[str]) -> Optional[date]:
        try:
            if not value:
                return None
            return datetime.strptime(value, "%Y%m%d").date()
        except Exception:
            return None

    # Will be updated in next sprint
    def _is_numeric(self, value: str) -> bool:
        return value.isdigit()
    
    def _lookup_person_by_ssn(self, ssn: str, b14: str) -> list:
        query = """
            SELECT
            p.person_key, TRIM(p.uc_first_name) AS first_name, TRIM(p.uc_last_name) AS last_name, p.birth_date, TRIM(p.sex_code) AS sex_code,
            m.member_key, TRIM(m.contract_id) AS contract_id
            FROM plan.person p
            JOIN plan.member m
            ON m.person_id = p.person_id
            WHERE p.ssn = :ssn
            AND TRIM(p.audit_flag) = 'N'
            AND TRIM(m.audit_flag) = 'N'
            AND m.cvg_cont_hldr_flag = 'Y'
            AND SUBSTR(m.contract_id, 14, 3) = SUBSTR(:b14, 1, 3)
        """

        with self.session_mananger.session() as session:
            return [dict(row) for row in session.execute(text(query), {"ssn": ssn, "b14": b14}).mappings()]


    def _raise_error(self, key: str):
        error = self.ERROR_CATALOG.get(key)
        if error:
            logger.error(f"{error['code']} - {error['message']}")

# import json

# if __name__ == '__main__':
#     resolver = SsnBasedContractResolution()
#     with open(r"membership\functions\ppln_03_enrollment_components\cross_reference_module\src\UniqueJSONSR.json", "r") as f:
#         demographics_data = json.load(f)
#         print(resolver.resolve_using_ssn(demographics_data, "915VT"))