"""Business layer: transactions, rules of the card, events. Called by api/ and the workers;
talks to the database only through repositories/. Errors are raised as Problem (RFC 9457)."""
