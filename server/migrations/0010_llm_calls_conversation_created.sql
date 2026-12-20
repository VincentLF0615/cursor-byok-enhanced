-- Serves latest_context_usage(conversation_id), which otherwise walks
-- llm_calls backwards through the created_at index as the table grows.
CREATE INDEX IF NOT EXISTS llm_calls_conversation_created
ON llm_calls(conversation_id, created_at_ms DESC);
