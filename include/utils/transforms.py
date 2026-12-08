def clean_and_calculate_net(records: list[dict], tax_rate: float = 0.12) -> list[dict]:
    """Filter invalid orders and calculate post-tax net revenue."""
    if not 0 <= tax_rate < 1:
        raise ValueError("tax_rate must be between 0 and 1")

    cleaned: list[dict] = []
    for row in records:
        gross = row.get("gross_amount", 0)
        order_date = row.get("order_date")
        if gross is not None and gross > 0 and order_date:
            cleaned.append(
                {
                    "order_id": row["order_id"],
                    "order_date": order_date,
                    "net_amount": round(gross * (1 - tax_rate), 2),
                }
            )
    return cleaned