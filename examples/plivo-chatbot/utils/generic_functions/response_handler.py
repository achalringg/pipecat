"""Response formatters for API responses.

This module contains formatter functions that process API responses
before they are returned to the LLM, allowing for custom formatting
and data transformation.
"""

import pandas as pd
from loguru import logger
from num_to_words import num_to_word as num2words

# Dictionary to store all registered response formatters
response_formatters = {}


def register_response_formatter(name):
    """Decorator to register a response formatter function."""

    def decorator(func):
        response_formatters[name] = func
        return func

    return decorator


# Example response formatter
@register_response_formatter("practo_slots_formatter")
async def practo_slots_formatter(response_data, args):
    def _num_to_word(num):
        return num2words(num, lang="en")

    """Process order details response."""
    logger.debug(
        f"Processing order details response for doctor: {args.get('doctor_id', 'unknown')}"
    )
    logger.debug(f"Response: {response_data}")

    slots_dict = response_data.get("slots", [])
    amount = response_data.get("amount", "Not Available")
    base_df = pd.DataFrame.from_records(slots_dict)
    base_df_processed_list = []

    for _, base_row in base_df.iterrows():
        slot_info = base_row.get("slots", [])
        slot_info_list = []
        row_dict = dict(base_row)
        row_dict.pop("slots", None)

        for slot_info_item in slot_info:
            slot_info_dict = {}

            for key, value in slot_info_item.items():
                if isinstance(value, list) and value:
                    for key_, value_ in value[0].items():
                        slot_info_dict[f"{key}_{key_}"] = value_
                else:
                    slot_info_dict[key] = value

            slot_info_list.append(slot_info_dict)

        slot_info_df = pd.DataFrame.from_records(slot_info_list)

        for key__, value__ in row_dict.items():
            if not isinstance(value__, list):
                slot_info_df[key__] = value__

        base_df_processed_list.append(slot_info_df)

    base_df_processed_df = pd.concat(base_df_processed_list, ignore_index=True)
    base_df_processed_df = base_df_processed_df.fillna({"banner_text": "", "relDay": ""})
    filtered_df = base_df_processed_df.query("available == True")

    if filtered_df.shape[0] > 0:
        date_filter = sorted(filtered_df.datestamp.unique())[:3]
        filtered_df = filtered_df[filtered_df.datestamp.isin(date_filter)]

        filtered_df["hour"] = (
            filtered_df["ts"]
            .astype("datetime64[ns]")
            .dt.hour.apply(lambda x: x - 12 if x > 12 else x)
            .astype(str)
        )
        filtered_df["hour"] = filtered_df.hour.apply(_num_to_word)

        filtered_df["minutes"] = filtered_df["ts"].astype("datetime64[ns]").dt.minute.astype(str)
        filtered_df["minutes"] = filtered_df.minutes.apply(
            lambda x: "" if x == "0" else _num_to_word(x)
        )

        filtered_df["prefix"] = (
            filtered_df["ts"]
            .astype("datetime64[ns]")
            .dt.hour.apply(lambda x: "pm" if x >= 12 else "am")
            .astype(str)
        )
        filtered_df["prefix"] = filtered_df.apply(
            lambda x: ("evening" if x["prefix"] == "pm" else "morning")
            if x["hour"] not in ("one", "two", "three", "twelve")
            else "",
            axis=1,
        )

        filtered_df["available_slot"] = (
            filtered_df["prefix"] + " " + filtered_df["hour"] + " " + filtered_df["minutes"]
        )
        filtered_df.drop(columns=["ts"], inplace=True)
        llm_df = filtered_df[
            ["date", "available_slot", "day", "weekDay", "relDay"]
        ].drop_duplicates()
        llm_df["consultation_fee"] = amount
        logger.debug(llm_df.to_markdown(index=False))
        return llm_df.to_markdown(index=False)
    else:
        return "No slots available"
