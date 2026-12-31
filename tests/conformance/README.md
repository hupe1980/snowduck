# Checking Snowflake behavior

Run `uv run --locked pytest -q tests/conformance`. To isolate one stored observation use `uv run --locked pytest tests/conformance/test_reference_replay.py -k leading_zero_suppressed`. The suite uses a local HTTP client. It needs no credentials.

Each case in [scalars.json](reference/scalars.json) records a synthetic query and its reference value and type, or a Snowflake error code. JSON comparison ignores indentation and object key order. Text retains whitespace. Decimal strings retain scale. SQL NULL, JSON null and an empty string have separate meanings.

To add a case, minimize the input to a deterministic expression. Execute it manually on a test warehouse using synthetic literals. Check the reference version, session settings and the individual statement, especially after an error in a batch. Review the ID, SQL and result together. Never store a raw response, credentials, account names or query handles.

[Known differences](reference/differences.json) must include the exact local outcome, a reason and an owner. They run on every pass. A changed failure or unexpected success fails the test. Remove an entry when the behavior is fixed and cover the corresponding Python or driver behavior.

The replay test checks a digest of the complete snapshot. After reviewing the diff, compute the new `REVIEWED` value from the repository root.

```sh
python -c 'import hashlib,json; print(hashlib.sha256(json.dumps(json.load(open("tests/conformance/reference/scalars.json")),sort_keys=True).encode()).hexdigest())'
```
