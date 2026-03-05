from typing import Dict, Any, Tuple


class FileTypeIdentifier:

    def __init__(self, config: Dict[str, Any], exit_codes: Dict[str, str]):
        self.config = config
        self.reconciliation_codes = ["HAI", "HAS", "HIS", "HSS", "HPI", "HPS"]
        self.exit_codes = exit_codes

    def identify_file_type(self, parsed_data) -> Tuple[str, str]:
        """
        Identify file type based on interchange data
        Returns: (file_type, step_function_invoked)
        """

        interchange_sender_id = parsed_data.get('InterchangeSenderID')
        interchange_receiver_id = parsed_data.get('InterchangeReceiverID')
        action_code = parsed_data.get('ActionCode')

        if not interchange_sender_id or len(interchange_sender_id) < 9:
            raise ValueError("Invalid InterchangeSenderID")

        bytes_7_9_interchange_sender_id = interchange_sender_id[6:9]

        if bytes_7_9_interchange_sender_id == "HIX":
            return self._process_hix_file_type(interchange_receiver_id, action_code)
        else:
            return self.config["file_type_historical"], self.exit_codes["FILE_TYPE_HISTORICAL_EXIT_CODE"]
        
    def _process_hix_file_type(self, interchange_receiver_id: str, action_code: str) -> Tuple[str, str]:
        """Process HIX file types"""
        if interchange_receiver_id and len(interchange_receiver_id) >= 9:
            bytes_7_9_interchange_receiver_id = interchange_receiver_id[6:9]

            if bytes_7_9_interchange_receiver_id in self.reconciliation_codes:
                return self.config["file_type_exchange_reconciliation"], \
                    self.exit_codes["FILE_TYPE_EXCHANGE_RECONCILIATION_EXIT_CODE"]

            if action_code == "4":
                return self.config["file_type_exchange_non_cms_audit"], \
                    self.exit_codes["FILE_TYPE_EXCHANGE_NON_CMS_AUDIT_EXIT_CODE"]

        return self.config["file_type_exchange_regular"], self.exit_codes["FILE_TYPE_EXCHANGE_REGULAR_EXIT_CODE"]

    def create_decision_params(self, parsed_data, file_type: str, exit_code: str) -> Dict[str, Any]:
        """Create decision parameters dictionary"""
        return {
            "file_type": file_type,
            "InterchangeSenderID": parsed_data.get('InterchangeSenderID'),
            "InterchangeReceiverID": parsed_data.get('InterchangeReceiverID'),
            "ActionCode": parsed_data.get('ActionCode'),
        }