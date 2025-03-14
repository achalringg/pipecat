"""Response handlers for API responses.

This module contains handler functions that process API responses
before they are returned to the LLM, allowing for custom formatting
and data transformation.
"""

from loguru import logger

# Dictionary to store all registered response handlers
response_handlers = {}


def register_response_handler(name):
    """Decorator to register a response handler function."""

    def decorator(func):
        response_handlers[name] = func
        return func

    return decorator


# Example response handler
@register_response_handler("order_details_handler")
async def order_details_handler(response_data, args):
    """Process order details response."""
    logger.debug(f"Processing order details response for order: {args.get('order_id', 'unknown')}")
    # Sample processing logic
    if "order_details" in response_data:
        # Format currency, dates, etc.
        if "amount" in response_data["order_details"]:
            amount = response_data["order_details"]["amount"]
            response_data["order_details"]["formatted_amount"] = f"₹{amount:,.2f}"
    return response_data
