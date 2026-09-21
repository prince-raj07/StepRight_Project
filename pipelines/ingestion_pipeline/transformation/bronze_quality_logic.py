def quarantine_rule(rules:dict):
    if not rules:
        raise ValueError("Rules cannot be empty.")
    return "NOT({})".format(" AND ".join(rules.values()))