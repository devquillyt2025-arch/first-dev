import pytest, json
from unittest.mock import patch, MagicMock
from membership.functions.ppln_03_enrollment_components.cross_reference_module.src.CrossReferenceModule import CrossReferenceModule, EnrollmentSourceProductResolver, MessageLogging, DoNotUseEnrollmentCrosswalk

class TestCrossReferenceModule:
    @pytest.fixture(autouse=True)
    def setup(self):
        with patch("membership.functions.ppln_03_enrollment_components.cross_reference_module.src.CrossReferenceModule.loadEnvironmentConfig") as mock_config, \
             patch("membership.functions.ppln_03_enrollment_components.cross_reference_module.src.CrossReferenceModule.MessageLogging") as mock_logging, \
             patch("membership.functions.ppln_03_enrollment_components.cross_reference_module.src.CrossReferenceModule.ExitCodesConstant") as mock_exitcodes, \
             patch("membership.functions.ppln_03_enrollment_components.cross_reference_module.src.CrossReferenceModule.PipelineDataAccess") as mock_data_access, \
             patch("membership.functions.ppln_03_enrollment_components.cross_reference_module.src.CrossReferenceModule.DBSessionManager") as mock_session_mgr:

            mock_config_return_value = [
                    "env": "DEV",
                    "FK_CODE_CATG_ID": "099",
                    "FK_CODE_VALUE_ID": "METABLE",
                    "void_flag": "N",
                    "code_catg_id": "BU"
            ]

            mock_exitcodes_return_value = {
                "READ_JSON_FAILURE": {"exit_code": "E001"},
                "FILE_TYPE_FAILURE": {"exit_code": "E002"},
                "CROSSREFERENCE_PROCESS_SUCCESS": {"exit_code": "S001"}
            }

            mock_logging.return_value.logging_stg_return_value = 999
            mock_logging.return_value.logging_decsn_return_value = None

            self.mock_data_access = mock_data_access.return_value
            self.mock_session_mgr = mock_session_mgr.return_value
            self.mock_session = MagicMock()
            self.mock_session_mgr.session.return_value.__enter__.return_value = self.mock_session

            self.module = CrossReferenceModule()

    def test_valid_process(self):
        self.mock_data_access.get_stage_execution.return_value = {
            "src_file_chunk_desc": json.dumps({
                "file_type": "Historical",
                "InterchangeSenderID": "ABC-12345"
            })
        }
        self.mock_session.execute.return_value.mappings().all.return_value = [{
            "plan_code": "ABCDE",
            "ct_plancode": "ABCDE",
            "useenrlxwalk": "Y",
            "enrlxwalkhist": "N"
        }]
        run_id, decsnParams, file_type = self.module.process(101, 1, "Cross_Reference_Module", 2, "s3://path/file.json")
        assert run_id == 999
        assert decsnParams["ENRLXWALKHIST"] == "N"
        assert decsnParams["PlanCode"] == "ABCDE"
        assert file_type == "Historical"

    def test_missing_json_chunk(self):
        self.mock_data_access.get_stage_execution.return_value = {"src_file_chunk_desc": None}
        with pytest.raises(ValueError) as excinfo:
            self.module.process(102, 1, "Cross_Reference_Module", 2, "s3://path/file.json")
        assert "E001" in str(excinfo.value)

    def test_invalid_file_type(self):
        self.mock_data_access.get_stage_execution.return_value = {
            "src_file_chunk_desc": json.dumps({"file_type": "Live", "InterchangeSenderID": "ABC-12345"})
        }
        with pytest.raises(ValueError) as excinfo:
            self.module.process(103, 1, "Cross_Reference_Module", 2, "s3://path/file.json")
        assert "E002" in str(excinfo.value)

    def test_missing_interchange_sender_id(self):
        self.mock_data_access.get_stage_execution.return_value = {
            "src_file_chunk_desc": json.dumps({"file_type": "Historical"})
        }
        with pytest.raises(SystemExit) as excinfo:
            self.module.process(104, 1, "Cross_Reference_Module", 2, "s3://path/file.json")
        assert excinfo.value.code == 1

    def test_invalid_sender_id_length(self):
        self.mock_data_access.get_stage_execution.return_value = {
            "src_file_chunk_desc": json.dumps({"file_type": "Historical", "InterchangeSenderID": "AB-12345"})
        }
        with pytest.raises(SystemExit) as excinfo:
            self.module.process(105, 1, "Cross_Reference_Module", 2, "s3://path/file.json")
        assert excinfo.value.code == 1

    def test_missing_plan_code_with_valid_ct_plancode(self):
        self.mock_data_access.get_stage_execution.return_value = {
            "src_file_chunk_desc": json.dumps({"file_type": "Historical", "InterchangeSenderID": "ABC-12345"})
        }
        self.mock_session.execute.return_value.mappings().all.return_value = [{
            "plan_code": None,
            "ct_plancode": "ABCDE",
            "useenrlxwalk": "Y",
            "enrlxwalkhist": "Y"
        }]
        run_id, decsnParams, file_type = self.module.process(106, 1, "Cross_Reference_Module", 2, "s3://path/file.json")
        assert run_id == 999
        assert decsnParams["ENRLXWALKHIST"] == "Y"
        assert decsnParams["PlanCode"] == "ABCDE"
        assert file_type == "Historical"
    
    def test_invalid_plan_code_length(self):
        self.mock_data_access.get_stage_execution.return_value = {
            "src_file_chunk_desc": json.dumps({"file_type": "Historical", "InterchangeSenderID": "ABC-12345"})
        }
        self.mock_session.execute.return_value.mappings().all.return_value = [{
            "plan_code": "AP",
            "ct_plancode": "ABCDE",
            "useenrlxwalk": "Y",
            "enrlxwalkhist": "N"
        }]

        run_id, decsnParams, file_type = self.module.process(107, 1, "Cross_Reference_Module", 2, "s3://path/file.json")
        assert run_id == 999
        assert decsnParams["PlanCode"] == "AP"

    def test_empty_db_result(self):
        self.mock_data_access.get_stage_execution.return_value = {
            "src_file_chunk_desc": json.dumps({"file_type": "Historical", "InterchangeSenderID": "ABC-12345"})
        }
        self.mock_session.execute.side_effect = IndexError("No rows")
        with pytest.raises(IndexError):
            self.module.process(108, 1, "Cross_Reference_Module", 2, "s3://path/file.json")

    def test_malformed_json(self):
        self.mock_data_access.get_stage_execution.return_value = {
            "src_file_chunk_desc": "invalid_json"
        }
        with pytest.raises(ValueError) as excinfo:
            self.module.process(109, 1, "Cross_Reference_Module", 2, "s3://path/file.json")

class TestEnrollmentSourceProductResolver:
    @pytest.fixture(autouse=True)
    def setup(self):
        self.base_json = {
            "Interchange": {
                "ISA": {"InterchangeSenderID": "915-VERMO-08341"},
                "Transactions": [
                    {
                        "Members": [
                            {
                                "Name": {"FirstName": "Barney", "LastName": "Dinosaur"},
                                "MemberReferences": [
                                    {"MemberReferenceQualifier": "1L", "MemberIdentifier": "VT2221200000"},
                                    {"MemberReferenceQualifier": "DX", "MemberIdentifier": "00"}
                                ],
                                "MemberDates": [
                                    {
                                        "MemberDateQualifier": "303",
                                        "MemberDateFormatQualifier": "D8",
                                        "MemberDateValue": "20250101"
                                    },
                                    {
                                        "MemberDateQualifier": "356",
                                        "MemberDateFormatQualifier": "D8",
                                        "MemberDateValue": "20250102"
                                    },
                                    {
                                        "MemberDateQualifier": "357",
                                        "MemberDateFormatQualifier": "D8",
                                        "MemberDateValue": "20250103"
                                    }
                                ],
                                "HealthCoverageDetails": [
                                    {
                                        "InsuranceTypeCode": "VVCSC001",
                                        "HealthCoverageReferences": [
                                            {"HealthCoverageReferenceQualifier": "CE", "HealthCoverageIdentifier": "915R"},
                                            {"HealthCoverageReferenceQualifier": "ZZ", "HealthCoverageIdentifier": "00"}
                                        ]
                                    }
                                ]
                            }
                        ]
                    }
                ]
            }
        }
        self.resolver = EnrollmentSourceProductResolver()

    def test_resolve_external_crosswalk(self, monkeypatch):
        monkeypatch.setattr(self.resolver.mslogging, "logging_decsn", lambda *args, **kwargs: None)
        result = self.resolver.resolve(self.base_json, "1", {"PlanCode": "915VT", "USEENRLXWALK": "Y", "ENRLXWALKHIST": "Y"}, "Historical", 3, 2)
        details = self.resolver.isa_members_source_details[1]
        assert details["Source_id"] == "VT2221200000"
        assert details["Product_id"] == "VVCSC001"
        assert details["As_of_Date"] == "20250102"

    def test_resolve_isa_crosswalk(self, monkeypatch):
        monkeypatch.setattr(self.resolver.mslogging, "logging_decsn", lambda *args, **kwargs: None)
        result = self.resolver.resolve(self.base_json, "1", {"PlanCode": "915VT", "USEENRLXWALK": "Y", "ENRLXWALKHIST": "N"}, "Historical", 3, 2)
        details = self.resolver.isa_members_source_details[1]
        assert details["Source_id"] == "915-VERMO-08341"
        assert details["Product_id"] == "915R"
        assert details["As_of_Date"] == "20250102"

    def test_missing_transactions(self, monkeypatch):
        empty_json = {
            "Interchange": {
                "ISA": {"InterchangeSenderID": "915-VERMO-08341"},
                "Transactions": []
            }
        }
        monkeypatch.setattr(self.resolver.mslogging, "logging_decsn", lambda *args, **kwargs: None)
        with pytest.raises(SystemExit):
            self.resolver.resolve(empty_json, "1", {"PlanCode": "915VT", "USEENRLXWALK": "Y"}, "Historical", 3, 2)

    def test_missing_references_values(self, monkeypatch):
        json_missing_refs = {
            "Interchange": {
                "ISA": {"InterchangeSenderID": "915-VERMO-08341"},
                "Transactions": [
                    {
                        "Members": [
                            {
                                "Name": {"FirstName": "Barney", "LastName": "Dinosaur"},
                                "MemberReferences": [
                                    {"MemberReferenceQualifier": "1L", "MemberIdentifier": ""},
                                    {"MemberReferenceQualifier": "DX", "MemberIdentifier": ""}
                                ],
                                "MemberDates": [
                                    {
                                        "MemberDateQualifier": "303",
                                        "MemberDateFormatQualifier": "DT",
                                        "MemberDateValue": "202501010232"
                                    },
                                    {
                                        "MemberDateQualifier": "356",
                                        "MemberDateFormatQualifier": "D8",
                                        "MemberDateValue": "202501"
                                    },
                                    {
                                        "MemberDateQualifier": "357",
                                        "MemberDateFormatQualifier": "",
                                        "MemberDateValue": ""
                                    }
                                ],
                                "HealthCoverageDetails": [
                                    {
                                        "InsuranceTypeCode": "",
                                        "HealthCoverageReferences": []
                                    }
                                ]
                            }
                        ]
                    }
                ]
            }
        }
        monkeypatch.setattr(self.resolver.mslogging, "logging_decsn", lambda *args, **kwargs: None)
        result = self.resolver.resolve(json_missing_refs, "1", {"PlanCode": "915VT", "USEENRLXWALK": "Y", "ENRLXWALKHIST": "Y"}, "Historical", 3, 2)
        details = self.resolver.isa_members_source_details[1]
        assert details["Source_id"] == "915-VERMO-08341"
        assert details["SourceID_Error_Code"] == "ME0RU02501"
        assert details["Product_id"] is None or details["Product_id"] == ""
        assert details["ProductID_Error_Code"] == "ME0RU03501"
        assert details["As_of_Date_Error_Code"] == "ME0RU00505"
        assert details["As_of_Date"] is None


class MockMessageLogging:
    def logging_decsn(self, run_id, ppin_id, stg_seq, log_entry, method_name):
        logging.info(f"Mock log: {log_entry} for {method_name}")

@pytest.fixture
def setup_subsidy():
    # Placeholder for actual fixture implementation
    # This assumes 'EnrollmentSourceProductResolver' is available
    # and has a 'resolve_subsidy_indicator' method.
    try:
        resolver = EnrollmentSourceProductResolver()
        resolver.msglogging = MockMessageLogging()
        return resolver
    except NameError:
        # If the class is not defined, we cannot run the tests,
        # but we include the code snippet as requested.
        pass

def test_subsidy_indicator_positive(setup_subsidy):
    json_data = {
        "MemberReportingCategories": {
            "ReportingCategory": {
                "EntityIdentifierCode": "75",
                "PremiumPayerName": "APTC AMT"
            },
            "ReportingCategoryReference": {
                "RefernceIdentificationQualifier": "9V",
                "RefernceIdentificationIdentifier": "150.00"
            }
        }
    }
    result = setup_subsidy.resolve_subsidy_indicator(json_data)
    assert result["SubsidyIndicator"] == "Y"

def test_subsidy_indicator_zero_amount(setup_subsidy):
    json_data = {
        "MemberReportingCategories": {
            "ReportingCategory": {
                "EntityIdentifierCode": "75",
                "PremiumPayerName": "APTC AMT"
            },
            "ReportingCategoryReference": {
                "RefernceIdentificationQualifier": "9V",
                "RefernceIdentificationIdentifier": "0"
            }
        }
    }
    result = setup_subsidy.resolve_subsidy_indicator(json_data)
    assert result["SubsidyIndicator"] == "N"

def test_subsidy_indicator_invalid_amount(setup_subsidy):
    json_data = {
        "MemberReportingCategories": {
            "ReportingCategory": {
                "EntityIdentifierCode": "75",
                "PremiumPayerName": "APTC AMT",
            },
            "ReportingCategoryReference": {
                "RefernceIdentificationQualifier": "9V",
                "RefernceIdentificationIdentifier": "abc"
            }
        }
    }
    result = setup_subsidy.resolve_subsidy_indicator(json_data)
    assert result["SubsidyIndicator"] == "N"

def test_subsidy_indicator_missing_fields(setup_subsidy):
    json_data = {}
    result = setup_subsidy.resolve_subsidy_indicator(json_data)
    assert result["SubsidyIndicator"] == "N"
    assert "SubsidyIndicator_Error_Code" in result

def test_subsidy_indicator_empty_json(setup_subsidy):
    result = setup_subsidy.resolve_subsidy_indicator({})
    assert result["SubsidyIndicator"] == "N"
    assert "SubsidyIndicator_Error_Code" in result


class TestDoNotUseEnrollmentCrosswalk:

    @pytest.fixture(autouse=True)
    def setup(self):
        with patch("membership.functions.ppln_03_enrollment_components.cross_reference_module.src.CrossReferenceModule.MessageLogging") as mock_msglogging, \
             patch("edge.building_blocks.ExitCodesConstant") as mock_exitcodes:
            mock_exitcodes.return_value = {
                "READ_JSON_FAILURE": {"Code": "E001"},
                "CROSSREFERENCE_PROCESS_SUCCESS": {"Code": "S001"}
            }

            self.mock_msglogging = mock_msglogging
            self.crosswalk = DoNotUseEnrollmentCrosswalk()
            self.prior_class_data = [101, {"PlanCode": "PLAN123"}, "Historical"]

            yield

    def test_valid_json_single_member(self):
        json_data = {
            "Interchange": {
                "ISA": {"InterchangeSenderID": "TEST"},
                "Transactions": [
                    {
                        "Members": [
                            {
                                "Name": {"MemberIdentifier": "001", "MemberFirstName": "Alice", "MemberNameLast": "Smith"},
                                "INS": {"MemberIndicator": "18"},
"HealthCoverageDetails": [
                                        {"HealthCoverageReferences": [{"HealthCoverageReferenceQualifier": "17", "HealthCoverageIdentifier": "PKG001"}]}
                                    ]
                                }
                            ]
                        }
                    ]
                }
            }

        result = self.crosswalk.resolve(json_data, self.prior_class_data, ppln_id=1, stg_seq=1)
        assert result[1]["MemberIdentifier"] == "001"
        assert result[1]["Rate_Package_ID"] == "PKG001"

    def test_multiple_members_multiple_transactions(self):
        json_data = {
            "Interchange": {
                "ISA": {"InterchangeSenderID": "TEST"},
                "Transactions": [
                    {
                        "Members": [
                            {
                                "Name": {"MemberIdentifier": "001", "MemberNameFirst": "Alice", "MemberNameLast": "Smith"},
                                "INS": {"MemberIndicator": "18"},
                                "HealthCoverageDetails": [
                                        {"HealthCoverageReferences": [{"HealthCoverageReferenceQualifier": "17", "HealthCoverageIdentifier": "PKG001"}]}
                                    ]
                                }
                            ]
                        }
                    ]
                }
            }

        result = self.crosswalk.resolve(json_data, self.prior_class_data, ppln_id=1, stg_seq=1)
        assert result[1]["MemberIdentifier"] == "001"
        assert result[1]["Rate_Package_ID"] == "PKG001"

    def test_multiple_members_multiple_transactions(self):
        json_data = {
            "Interchange": {
                "ISA": {"InterchangeSenderID": "TEST"},
                "Transactions": [
                    {
                        "Members": [
                            {
                                "Name": {"MemberIdentifier": "001", "MemberNameFirst": "Alice", "MemberNameLast": "Smith"},
                                "INS": {"MemberIndicator": "18"},
                                "HealthCoverageDetails": [
                                        {"HealthCoverageReferences": [{"HealthCoverageReferenceQualifier": "17", "HealthCoverageIdentifier": "PKG001"}]}
                                    ]
                                }
                            ]
                        }
                    ]
                }
            }

        result = self.crosswalk.resolve(json_data, self.prior_class_data, ppln_id=1, stg_seq=1)
        assert result[1]["MemberIdentifier"] == "001"
        assert result[1]["Rate_Package_ID"] == "PKG001"

    def test_multiple_members_multiple_transactions(self):
        json_data = {
            "Interchange": {
                "ISA": {"InterchangeSenderID": "TEST"},
                "Transactions": [
                    {
                        "Members": [
                            {
                                "Name": {"MemberIdentifier": "001", "MemberNameFirst": "Alice", "MemberNameLast": "Smith"},
                                "INS": {"MemberIndicator": "18"},
                                "HealthCoverageDetails": [
                                    {"HealthCoverageReferences": [{"HealthCoverageReferenceQualifier": "17", "HealthCoverageIdentifier": "PKG001"}]}
                                ]
                            },
                            {
                                "Name": {"MemberIdentifier": "002", "MemberNameFirst": "Bob", "MemberNameLast": "Jones"},
                                "INS": {"MemberIndicator": "01"},
                                "HealthCoverageDetails": [{"HealthCoverageReferences": [{"HealthCoverageReferenceQualifier": "17", "HealthCoverageIdentifier": "PKG002"}]}]
                            },
                        ]
                    },
                    {
                        "Members": [
                            {
                                "Name": {"MemberIdentifier": "003", "MemberNameFirst": "Carol", "MemberNameLast": "Lee"},
                                "INS": {"MemberIndicator": "18"},
                                "HealthCoverageDetails": [{"HealthCoverageReferences": [{"HealthCoverageReferenceQualifier": "17", "HealthCoverageIdentifier": "PKG003"}]}]
                            }
                        ]
                    }
                ]
            }
        }
        result = self.crosswalk.resolve(json_data, self.prior_class_data, ppln_id=1, stg_seq=1)
        assert len(result) == 4 # 3 members + 1 plan code
        assert result[1]["Rate_Package_ID"] == "PKG001"
        assert result[2]["Rate_Package_ID"] == "PKG002"
        assert result[3]["Rate_Package_ID"] == "PKG003"

    def test_missing_interchange_triggers_exit(self):
        with pytest.raises(SystemExit) as e:
            self.crosswalk.resolve({}, self.prior_class_data, ppln_id=1, stg_seq=1)
        assert e.value.code == 1

    def test_missing_transactions_triggers_exit(self):
        json_data = {"Interchange": {"ISA": {}, "Transactions": []}}
        with pytest.raises(SystemExit) as e:
            self.crosswalk.resolve(json_data, self.prior_class_data, ppln_id=1, stg_seq=1)
        assert e.value.code == 1

    def test_missing_member_indicator(self):
        json_data = {
            "Interchange": {
                "ISA": {"InterchangeSenderID": "TEST"},
                "Transactions": [
                    {
                        "Members": [
                            {
                                "Name": {"MemberIdentifier": "004", "MemberFirstName": "Dana", "MemberNameLast": "White"},
                                "INS": {},
                                "HealthCoverageDetails": [{"HealthCoverageReferences": [{"HealthCoverageReferenceQualifier": "17", "HealthCoverageIdentifier": "PKG004"}]}]
                            }
                        ]
                    }
                ]
            }
        }

        result = self.crosswalk.resolve(json_data, self.prior_class_data, ppln_id=1, stg_seq=1)
        assert result[1]["Rate_Package_ID"] == "PKG004"

    def test_empty_health_coverage_details(self):
        json_data = {
            "Interchange": {
                "ISA": {"InterchangeSenderID": "TEST"},
                "Transactions": [
                    {
                        "Members": [
                            {
                                "Name": {"MemberIdentifier": "005", "MemberFirstName": "Eve", "MemberNameLast": "Stone"},
                                "INS": {"MemberIndicator": "18"},
                                "HealthCoverageDetails": [{"HealthCoverageReferences": [{"HealthCoverageReferenceQualifier": "17", "HealthCoverageIdentifier": ""}]}]
                            }
                        ]
                    }
                ]
            }
        }
        result = self.crosswalk.resolve(json_data, self.prior_class_data, ppln_id=1, stg_seq=1)
        assert "ME00617500 - Rate Package is required" in result[1]["Rate_Package_ID_Error_Code"]

    def test_empty_rate_package_id(self):
        json_data = {
            "Interchange": {
                "ISA": {"InterchangeSenderID": "TEST"},
                "Transactions": [
                    {
                        "Members": [
                            {
                                "Name": {"MemberIdentifier": "005", "MemberNameFirst": "Eve", "MemberNameLast": "Stone"},
                                "INS": {"MemberIndicator": "18"},
                                "HealthCoverageDetails": [{"HealthCoverageReferences": [{"HealthCoverageReferenceQualifier": "17", "HealthCoverageIdentifier": ""}]}]
                            }
                        ]
                    }
                ]
            }
        }
        result = self.crosswalk.resolve(json_data, self.prior_class_data, ppln_id=1, stg_seq=1)
        assert "ME00617500 - Rate Package is required" in result[1]["Rate_Package_ID_Error_Code"]


    def test_no_rate_package_id(self):
        json_data = {
            "Interchange": {
                "ISA": {"InterchangeSenderID": "TEST"},
                "Transactions": [
                    {
                        "Members": [
                            {
                                "Name": {"MemberIdentifier": "005", "MemberNameFirst": "Eve", "MemberNameLast": "Stone"},
                                "INS": {"MemberIndicator": "18"},
                                "HealthCoverageDetails": [{"HealthCoverageReferences": [{"HealthCoverageReferenceQualifier": "18", "HealthCoverageIdentifier": "PKG005"}]}]
                            }
                        ]
                    }
                ]
            }
        }
        result = self.crosswalk.resolve(json_data, self.prior_class_data, ppln_id=1, stg_seq=1)
        assert "ME00617500 - Rate Package is required" in result[1]["Rate_Package_ID_Error_Code"]

    def test_malformed_references_type(self):
        json_data = {
            "Interchange": {
                "ISA": {"InterchangeSenderID": "TEST"},
                "Transactions": [
                    {
                        "Members": [
                            {
                                "Name": {"MemberIdentifier": "006", "MemberNameFirst": "Frank", "MemberNameLast": "Black"},
                                "INS": {"MemberIndicator": "18"},
                                "HealthCoverageDetails": [{"HealthCoverageReferences": "not-a-list"}]
                            }
                        ]
                    }
                ]
            }
        }
        with pytest.raises(SystemExit) as e:
            self.crosswalk.resolve(json_data, self.prior_class_data, ppln_id=1, stg_seq=1)
        assert e.value.code == 1

    def test_logging_called_on_failure(self):
        with pytest.raises(SystemExit):
            self.crosswalk.resolve({}, self.prior_class_data, ppln_id=1, stg_seq=1)
        self.mock_msglogging.return_value.logging_decsn.assert_called()

class TestEnrollmentSourceProductResolverExchange:
    @pytest.fixture(autouse=True)
    def setup(self):
        self.resolver = EnrollmentSourceProductResolver()

    def make_json(self, dates):
        """Helper to build base_json with given dates list."""
        return {
            "Interchange": {
                "ISA": {"InterchangeSenderID": "710-MIHIX-NASC5"},
                "Transactions": [
                    {
                        "Members": [
                            {
                                "Name": [{"FirstName": "Barney", "LastName": "Dinosaur"}],
                                "MemberReferences": [
                                    {"MemberReferenceQualifier": "IL", "MemberIdentifier": "V12221200000"},
                                    {"MemberReferenceQualifier": "DX", "MemberIdentifier": "00"},
                                ],
                                "MemberDates": dates,
                                "HealthCoverageDetails": [
                                    {
                                        "InsuranceTypeCode": "VVCSC001",
                                        "HealthCoverageReferences": [
                                            {"HealthCoverageReferenceQualifier": "CE", "HealthCoverageIdentifier": "915R"},
                                            {"HealthCoverageReferenceQualifier": "ZZ", "HealthCoverageIdentifier": "00"},
                                        ]
                                    }
                                ]
                            }
                        ]
                    }
                ]
            }
        }

    def test_as_of_date_returns_356_if_all_exist(self, monkeypatch):
        monkeypatch.setattr(self.resolver.msglogging, "logging_decsn", lambda *a, **k: None)
        dates = [
            {"MemberDateQualifier": "303", "MemberDateFormatQualifier": "D8", "MemberDateValue": "20250101"},
            {"MemberDateQualifier": "356", "MemberDateFormatQualifier": "D8", "MemberDateValue": "20250102"},
            {"MemberDateQualifier": "357", "MemberDateFormatQualifier": "D8", "MemberDateValue": "20250103"},
        ]
        result = self.resolver.resolve(
            self.make_json(dates),
            ("1", {"PlanCode": "915VT", "USEENRLXWALK": "Y"}, "ENRLXWLKEXCH", "Exchange-Regular"),
            3, 2
        )
        details = self.resolver.isa_members_source_details[1]
        assert details["As_of_Date"] == "20250102"  # 356 wins if all exist

    def test_as_of_date_returns_303_if_303_and_357_exist(self, monkeypatch):
        monkeypatch.setattr(self.resolver.msglogging, "logging_decsn", lambda *a, **k: None)
        dates = [
            {"MemberDateQualifier": "303", "MemberDateFormatQualifier": "D8", "MemberDateValue": "20250101"},
            {"MemberDateQualifier": "357", "MemberDateFormatQualifier": "D8", "MemberDateValue": "20250103"},
        ]
        result = self.resolver.resolve(
            self.make_json(dates),
            ("1", {"PlanCode": "915VT", "USEENRLXWALK": "Y"}, "ENRLXWLKEXCH", "Exchange-Regular"),
            3, 2
        )
        details = self.resolver.isa_members_source_details[1]
        assert details["As_of_Date"] == "20250101"  # 303 wins if 303+357 exist

    def test_as_of_date_returns_357_if_only_357_exists(self, monkeypatch):
        monkeypatch.setattr(self.resolver.msglogging, "logging_decsn", lambda *a, **k: None)
        dates = [
            {"MemberDateQualifier": "357", "MemberDateFormatQualifier": "D8", "MemberDateValue": "20250103"},
        ]
        result = self.resolver.resolve(
            self.make_json(dates),
            ("1", {"PlanCode": "915VT", "USEENRLXWALK": "Y"}, "ENRLXWLKEXCH", "Exchange-Regular"),
            3, 2
        )
        details = self.resolver.isa_members_source_details[1]
        assert details["As_of_Date"] == "20250103"  # 357 wins if no 356/303

    def test_as_of_date_returns_error_if_none_exist(self, monkeypatch):
        monkeypatch.setattr(self.resolver.msglogging, "logging_decsn", lambda *a, **k: None)
        dates = [] # no 356, 303, or 357 at all
        result = self.resolver.resolve(
            self.make_json(dates),
            ("1", {"PlanCode": "915VT", "USEENRLXWALK": "Y"}, "ENRLXWLKEXCH", "Exchange-Regular"),
            3, 2
        )
        details = self.resolver.isa_members_source_details[1]
        assert details.get("As_of_Date_Error_Code") == "MEHPI01525 - Date loop is required to read the Enrollment Crosswalk table"

    def test_as_of_date_returns_error_if_value_empty(self, monkeypatch):
        monkeypatch.setattr(self.resolver.msglogging, "logging_decsn", lambda *a, **k: None)
        dates = [
            {"MemberDateQualifier": "356", "MemberDateFormatQualifier": "D8", "MemberDateValue": ""},
            {"MemberDateQualifier": "303", "MemberDateFormatQualifier": "D8", "MemberDateValue": ""},
            {"MemberDateQualifier": "357", "MemberDateFormatQualifier": "D8", "MemberDateValue": ""},
        ]
        result = self.resolver.resolve(
            self.make_json(dates),
            ("1", {"PlanCode": "915VT", "USEENRLXWALK": "Y"}, "ENRLXWLKEXCH", "Exchange-Regular"),
            3, 2
        )
        details = self.resolver.isa_members_source_details[1]
        assert details.get("As_of_Date_Error_Code") == "MER00505 - As of Date is invalid"