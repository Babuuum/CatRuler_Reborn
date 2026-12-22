BEGIN;
ALTER TABLE publication_f6.generation_diagnostic
    DROP CONSTRAINT generation_diagnostic_reason_check,
    ADD CONSTRAINT generation_diagnostic_reason_check CHECK (reason IN (
        'caption_body_read','caption_body_close','caption_encoding','caption_wire_cap',
        'caption_decoded_cap','caption_decode','caption_quota_unconfirmed','caption_result_binding',
        'caption_shape','caption_finish_length','caption_finish_unconfirmed',
        'caption_content_missing','caption_too_long','caption_format',
        'pre_wire_unconfirmed','connect_timeout','read_timeout','write_timeout','pool_timeout',
        'operation_timeout','transport_error','upstream_http','response_invalid_or_unconfirmed',
        'storage_or_ack_unconfirmed','free_cap_exhausted'
    ));
ALTER TABLE publication_f6.caption_attempt
    DROP CONSTRAINT caption_attempt_reason_check,
    ADD CONSTRAINT caption_attempt_reason_check CHECK (reason IN (
        'caption_body_read','caption_body_close','caption_encoding','caption_wire_cap',
        'caption_decoded_cap','caption_decode','caption_quota_unconfirmed','caption_result_binding',
        'caption_shape','caption_finish_length','caption_finish_unconfirmed',
        'caption_content_missing','caption_too_long','caption_format',
        'authority_unverified','pre_wire_unconfirmed','connect_timeout','read_timeout',
        'write_timeout','pool_timeout','operation_timeout','transport_error','upstream_http',
        'response_invalid_or_unconfirmed','storage_or_ack_unconfirmed','free_cap_exhausted',
        'caption_accepted'
    ));
COMMIT;
