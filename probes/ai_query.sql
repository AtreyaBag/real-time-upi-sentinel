-- Does ai_query work on this workspace? Expect one short answer.
SELECT ai_query(
  'databricks-meta-llama-3-3-70b-instruct',
  'In one sentence, why is a new device followed by a large UPI transfer suspicious?'
) AS answer;
