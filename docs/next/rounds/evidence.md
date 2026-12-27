# Cursor evidence

Baseline 6d3db8834. The cursor discarded membership in column discovery and subscribed
to coarse bytes before asking how many rows survived. Membership already fits a zone
table and Condition::prove. Refinement changes the inputs of an open, without changing
which rows are true. Keep the outer slot and its subscribers, and use the finer plan
inside that open.

Verification and step 1 pending.
