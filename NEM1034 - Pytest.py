from contract_resolver import ContractResolver


# ------------------------------------------------
# Common test input builders
# ------------------------------------------------
def attribute_with_2100B(self):
    return {
        "Interchange": {
            "Transactions": [
                {
                    "MemberLevelDetailSegments": [
                        {
                            "2100BSegmentNM1IncorrectMemberName": {
                                "PriorIncorrectMemberNameFirst": "John",
                                "PriorIncorrectMemberNameLast": "Doe",
                            },
                            "2100BSegmentDMGIncorrectMemberDemographics": {
                                "PriorIncorrectMemberDemographicsDateOfBirth": "19901010",
                                "PriorIncorrectMemberDemographicGenderCode": "M",
                            },
                            "2100ASegmentNM1MemberName": {
                                "MemberNameLast": "User",
                                "MemberNameFirst": "Fallback",
                                
                            },
                            "2100ASegmentDMGMemberDemographics": {
                                "MemberDemographicsDateOfBirth": "19901010",
                                "MemberDemographicGenderCode": "M",
                            },
                        }
                    ]
                }
            ]
        }
    }


def attribute_with_2100A_only(self):
    return {
        "Interchange": {
            "Transactions": [
                {
                    "MemberLevelDetailSegments": [
                        {
                            "2100BSegmentNM1IncorrectMemberName": {},
                            "2100BSegmentDMGIncorrectMemberDemographics": {},
                            "2100ASegmentNM1MemberName": {
                                "MemberNameFirst": "Doe",
                                "MemberNameLast": "John",
                            },
                            "2100ASegmentDMGMemberDemographics": {
                                "MemberDemographicsDateOfBirth": "19901010",
                                "MemberDemographicGenderCode": "M",
                            },
                        }
                    ]
                }
            ]
        }
    }

# ------------------------------------------------
# Test Case 1: AC1 – Loop 2100B → single contract
# ------------------------------------------------
def test_ac1_single_contract_2100b(self):
    resolver = ContractResolver()
    resolver.fetch_active_subscriber_contracts = lambda normalized_demographics: ["C123"]

    result = resolver.resolve_contract_using_demographics(self.attribute_with_2100B(), "bl4", "Subscriber")

    assert result["Contract_ID"] == "C123"

# ------------------------------------------------
# Test Case 2: AC2 – Loop 2100A → single contract
# ------------------------------------------------
def test_ac2_single_contract_2100a(self):
    resolver = ContractResolver()
    resolver.fetch_active_subscriber_contracts = lambda **kwrags: ["C123"]

    result = resolver.resolve_contract_using_demographics(self.attribute_with_2100A_only(), "bl4", "Subscriber")

    assert result["Contract_ID"] == "C123"

# ------------------------------------------------
# Test Case 3: AC4 – No contract found
# ------------------------------------------------
def test_ac4_no_contract_found(self):
    resolver = ContractResolver()
    resolver.fetch_active_subscriber_contracts = lambda **kwargs: []

    result = resolver.resolve_contract_using_demographics(self.attribute_with_2100B(), "bl4", "Subscriber")
    # No contract → new contract generation path
    assert result is None or result.get("Contract_ID", "") == ""

# ------------------------------------------------
# Test Case 4: AC5 – Multiple contracts found
# ------------------------------------------------
def test_ac5_multiple_contracts(self):
    resolver = ContractResolver()
    resolver.fetch_active_subscriber_contracts = lambda **kwargs: ["C1", "C2"]

    result = resolver.resolve_contract_using_demographics(self.attribute_with_2100B(), "bl4", "Subscriber")

    assert result["contract_ID"] == ""



