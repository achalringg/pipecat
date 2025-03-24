base_tools = [  # noqa: D100
    {
        "name": "end_call",
        "description": "End the current call when the conversation has reached a natural conclusion or user says bye or tells to cut the call or speak with you later as they are busy.",
        "parameters": {
            "type": "object",
            "properties": {
                "final_message": {
                    "type": "string",
                    "description": "The final message to say to the user before ending the call. Should be a polite goodbye message appropriate for the conversation context. Keep is short and less than 15 words.",
                }
            },
            "required": ["final_message"],
        },
    }
]
