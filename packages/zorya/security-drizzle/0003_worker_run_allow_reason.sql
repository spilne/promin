ALTER TABLE zorya_security_data.zsec_audit_record
  DROP CONSTRAINT zsec_audit_record_decision_value_ck;

ALTER TABLE zorya_security_data.zsec_audit_record
  ADD CONSTRAINT zsec_audit_record_decision_value_ck CHECK (decision_reason IN ('operator_allow','access_role_allow','knowledge_grant_allow','self_identity_allow','worker_run_allow','permission_denied','namespace_denied','principal_disabled','identity_unknown','act_for_required','wrong_plane'));
