+++
title = "Test Snowflake Cortex AI functions locally"
description = "Use deterministic Python callbacks, NuVec and Qwen, OpenAI or another provider to test Snowflake AI functions in local SQL."
weight = 8
[extra]
label = "Cortex AI functions"
+++

SnowDuck runs registered Python callbacks for [Cortex AI functions](https://docs.snowflake.com/en/user-guide/snowflake-cortex/aisql). Install `python -m pip install 'snowduck[ai]'` and pass a mapping of SQL names to synchronous callables as `ai_functions`. SnowDuck includes no model and makes no inference requests by default.

## Start with a repeatable test

Use fixed answers to check the SQL around a model. This example catches a change in the label name, argument order or JSON path. It runs offline.

```python
import snowduck

def classify(text, labels):
    answer = {"Cannot sign in": "access", "Invoice missing": "billing"}[text]
    assert answer in labels
    return {"labels": [answer]}

with snowduck.connect(ai_functions={"AI_CLASSIFY": classify}) as db:
    row = db.cursor().execute("""
        SELECT AI_CLASSIFY(?, ['access', 'billing']):labels[0]::VARCHAR
    """, ("Cannot sign in",)).fetchone()
    assert row == ("access",)
```

Register callbacks on `snowduck.connect()`, `snowduck.Connector()`, `snowduck.patch_snowflake()` or `snowduck.server.create_app()`. Sessions on one engine share callbacks. Use an in-memory engine per test.

`cursor.describe()` can inspect scalar projections without calling the provider. It rejects table arguments that require a callback to determine the schema.

## What should my callback return?

The table lists the supported positional forms. Square brackets around an argument indicate that it is optional. Give your callable the corresponding parameters. Validate input, model aliases and domain-specific keys in your application.

| SQL operation | Python result | Local SQL result |
|---|---|---|
| [AI_CLASSIFY](https://docs.snowflake.com/en/sql-reference/functions/ai_classify)(input, labels[, config]) | `{"labels": ["billing"]}` | OBJECT |
| [AI_COMPLETE](https://docs.snowflake.com/en/sql-reference/functions/ai_complete)(model, prompt[, parameters]) | `str` | TEXT |
| [AI_EMBED](https://docs.snowflake.com/en/sql-reference/functions/ai_embed)(model, input) | Nonempty list of finite numbers | ARRAY of doubles |
| [AI_EXTRACT](https://docs.snowflake.com/en/sql-reference/functions/ai_extract)(input, fields) | `{"response": {"name": "Ada"}}` | OBJECT |
| [AI_FILTER](https://docs.snowflake.com/en/sql-reference/functions/ai_filter)(predicate[, input]) | `bool` | BOOLEAN |
| [AI_MULTI_EMBED](https://docs.snowflake.com/en/sql-reference/functions/ai_multi_embed)(model, input[, options]) | Object with a `value` list of embeddings and metadata | OBJECT |
| [AI_PARSE_DOCUMENT](https://docs.snowflake.com/en/sql-reference/functions/ai_parse_document)(file[, options]) | `{"content": "…", "metadata": {"pageCount": 1}}` | JSON text |
| [AI_REDACT](https://docs.snowflake.com/en/sql-reference/functions/ai_redact)(text[, categories]) | `str` | TEXT |
| [AI_SENTIMENT](https://docs.snowflake.com/en/sql-reference/functions/ai_sentiment)(text[, categories]) | `{"categories": [{"name": "overall", "sentiment": "positive"}]}` | OBJECT |
| [AI_SIMILARITY](https://docs.snowflake.com/en/sql-reference/functions/ai_similarity)(a, b[, config]) | Finite number from −1 to 1 | REAL |
| [AI_TRANSCRIBE](https://docs.snowflake.com/en/sql-reference/functions/ai_transcribe)(file[, options]) | `{"text": "hello"}` | JSON text |
| [AI_TRANSLATE](https://docs.snowflake.com/en/sql-reference/functions/ai_translate)(text, source, target) | `str` | TEXT |

Return a Python dictionary for OBJECT and JSON text. SnowDuck serializes it once. SQL arrays usually arrive as lists, while JSON arguments can arrive as serialized strings. `TO_FILE('@demo', 'receipt.pdf')` passes `{"stage": "@demo", "path": "receipt.pdf"}`. Treat it as untrusted data. Prefer looking up an approved fixture by ID. SnowDuck opens no file for this call.

SQL NULL skips inference. A callback can return `None` for an unavailable result. Exceptions and incompatible return types fail the statement with a generic error identifying the function. Debug the callable directly with a synthetic input. The bridge checks return types. Providers own any label constraints, language coverage, vector dimensions and nested schemas.

## Can I pass named arguments?

For [single-string AI_COMPLETE](https://docs.snowflake.com/en/sql-reference/functions/ai_complete-single-string), use either positional arguments or the names `model`, `prompt` and optional `model_parameters`. Bind `?` values in SQL order. The callback always receives the model first, then the prompt and, if supplied, a JSON string containing the options.

```python
import json
import snowduck

def complete(model, prompt, options):
    assert model == "triage"
    assert json.loads(options) == {"max_tokens": 8}
    return {"Cannot sign in": "access"}[prompt]

with snowduck.connect(ai_functions={"AI_COMPLETE": complete}) as db:
    sql = """SELECT AI_COMPLETE(
        prompt => ?, model_parameters => {'max_tokens': ?}, model => ?
    )"""
    row = db.cursor().execute(sql, ("Cannot sign in", 8, "triage")).fetchone()
    assert row == ("access",)
```

Use positional arguments for the other functions. Mixing named and positional arguments, repeating a name or requesting an unsupported option such as `show_details` fails before dispatch. Your callback should validate any options before applying them to a model.

## Connect a local or hosted model

Choose an alias in your SQL, such as `AI_COMPLETE('brief', ?)`. Resolve it in Python. Load a model or client once and reuse it across calls.

### NuVec and Qwen

This adapter takes a preloaded [NuVec LocalModel](https://hupe1980.github.io/nuvec/docs/python/) with a Qwen chat template and its tokenizer. Use a trusted local snapshot and matching Python and native versions. For embeddings, use a dedicated embedding checkpoint.

```python
def local_completion(model, tokenizer):
    def complete(alias, prompt):
        if alias != "brief" or len(prompt) > 512:
            raise ValueError("Check model alias and prompt size")
        text = tokenizer.apply_chat_template(
            [{"role": "user", "content": prompt}],
            tokenize=False, add_generation_prompt=True, enable_thinking=False,
        )
        return model.generate(text, temperature=0, max_tokens=64).text.strip()
    return complete
```

Register `{"AI_COMPLETE": local_completion(model, tokenizer)}`. A text checkpoint covers text generation. Image, speech and document inputs need implementations that handle those modalities.

### OpenAI or another hosted provider

This adapter accepts an initialized [OpenAI client](https://developers.openai.com/api/docs/quickstart) and one model chosen by the application. Executing a query with this callback sends the prompt to that provider and may incur charges. Keep credentials outside SQL. Set deadlines and retry limits on the client and enforce a call budget in your application.

```python
def hosted_completion(client, model):
    def complete(alias, prompt):
        if alias != "brief" or len(prompt) > 512:
            raise ValueError("Check model alias and prompt size")
        response = client.responses.create(
            model=model, input=prompt, max_output_tokens=128, store=False,
        )
        return response.output_text
    return complete
```

Register `{"AI_COMPLETE": hosted_completion(client, model)}`. For extraction and classification, map validated [structured output](https://developers.openai.com/api/docs/guides/structured-outputs) into the dictionaries above. Handle refusals and incomplete responses explicitly. Check your provider's [data controls](https://developers.openai.com/api/docs/guides/your-data) before sending any rows.

## How do I evaluate or customize a function?

From the checkout run `uv run --locked python examples/ai_evaluation.py`. The [evaluation example](https://github.com/hupe1980/snowduck/blob/main/examples/ai_evaluation.py) tests four labeled support tickets. The default fixture checks the SQL wiring. To measure a model, pass your callback to `evaluate` and review errors, missing answers, invalid labels and incorrect classifications by ticket ID.

Custom `AI_` functions such as `AI_SUMMARY` return text. Verify model quality, native VECTOR metadata, managed jobs and billing in Snowflake.

**Use trusted clients only.** Any connected client can invoke a callback repeatedly. Limit the input rows before calling a provider. Rolling back SQL cannot undo a provider request.
