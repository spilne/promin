CREATE TABLE zorya_security_data.zsec_provider_access_binding (
  provider_id text NOT NULL,
  user_id text NOT NULL,
  namespace_id text NOT NULL,
  access_role text NOT NULL,
  CONSTRAINT zsec_provider_access_binding_pkey
    PRIMARY KEY (provider_id, user_id, namespace_id, access_role),
  CONSTRAINT zsec_provider_access_binding_user_id_fkey
    FOREIGN KEY (user_id) REFERENCES zorya_security_data.zsec_user(id) ON DELETE CASCADE,
  CONSTRAINT zsec_provider_access_binding_provider_ck
    CHECK (zorya_security_data.zsec_safe_text(provider_id, 256, 512)),
  CONSTRAINT zsec_provider_access_binding_namespace_ck
    CHECK (zorya_security_data.zsec_safe_text(namespace_id, 256, 512)),
  CONSTRAINT zsec_provider_access_binding_role_ck
    CHECK (zorya_security_data.zsec_safe_text(access_role, 256, 512))
);
CREATE INDEX zsec_provider_access_binding_user_idx
  ON zorya_security_data.zsec_provider_access_binding(user_id);

ALTER TABLE zorya_security_data.zsec_session
  ADD COLUMN provider_id text,
  ADD COLUMN provider_issuer text,
  ADD COLUMN provider_subject text,
  ADD COLUMN provider_validated_at bigint,
  ADD CONSTRAINT zsec_session_provider_identity_ck CHECK (
    (provider_id IS NULL AND provider_issuer IS NULL AND provider_subject IS NULL AND provider_validated_at IS NULL)
    OR
    (auth_method='oidc' AND provider_id IS NOT NULL AND provider_issuer IS NOT NULL AND provider_subject IS NOT NULL AND provider_validated_at IS NOT NULL)
  ),
  ADD CONSTRAINT zsec_session_provider_id_ck
    CHECK (zorya_security_data.zsec_safe_text(provider_id, 256, 512)),
  ADD CONSTRAINT zsec_session_provider_issuer_ck
    CHECK (zorya_security_data.zsec_safe_text(provider_issuer, 2048, 4096)),
  ADD CONSTRAINT zsec_session_provider_subject_ck
    CHECK (zorya_security_data.zsec_safe_text(provider_subject, 256, 512)),
  ADD CONSTRAINT zsec_session_provider_validated_at_ck
    CHECK (provider_validated_at BETWEEN -9007199254740991 AND 9007199254740991);
