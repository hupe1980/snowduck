"""Evaluate the same support tickets with a fixture or a supplied completion function."""

from collections import Counter
from collections.abc import Callable
from time import perf_counter

from snowflake.connector.errors import ProgrammingError

import snowduck

TICKETS = [
    (1, "Cannot sign in", "access"),
    (2, "I need a copy of my invoice", "billing"),
    (3, "Please reset my password", "access"),
    (4, "I was charged twice", "billing"),
]
LABELS = {"access", "billing"}
PROMPT = "Reply with one word, access or billing. Ticket: "
ANSWERS = {PROMPT + text: label for _, text, label in TICKETS}


def evaluate(complete: Callable[[str, str], str | None]) -> Counter[str]:
    """Run one statement per ticket so a single provider failure is measurable."""
    outcomes: Counter[str] = Counter()
    with snowduck.connect(ai_functions={"AI_COMPLETE": complete}) as db:
        cursor = db.cursor()
        for ticket_id, text, label in TICKETS:
            try:
                cursor.execute(
                    "SELECT AI_COMPLETE(prompt => ?, model => 'triage')",
                    (PROMPT + text,),
                )
                prediction = cursor.fetchone()[0]
            except ProgrammingError:
                outcome = "error"
            else:
                if prediction is None:
                    outcome = "missing"
                elif prediction not in LABELS:
                    outcome = "invalid"
                else:
                    outcome = "correct" if prediction == label else "incorrect"
            outcomes[outcome] += 1
            print(f"Ticket {ticket_id}  {label}  {outcome}")
    return outcomes


def fixture(model: str, prompt: str) -> str:
    """Reviewed answers for an offline SQL regression check."""
    assert model == "triage"
    return ANSWERS[prompt]


if __name__ == "__main__":
    start = perf_counter()
    results = evaluate(fixture)
    print(
        f"{results['correct']}/{len(TICKETS)} correct in {perf_counter() - start:.3f}s"
    )
    assert results == {"correct": len(TICKETS)}
