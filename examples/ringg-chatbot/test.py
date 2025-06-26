# import google.auth.transport.requests
# import openai
# from google.auth import default
# import time

# # TODO(developer): Update and un-comment below lines
# project_id = "desivocalprod01"
# location = "us-central1"

# # Programmatically get an access token
# credentials, _ = default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
# credentials.refresh(google.auth.transport.requests.Request())

# # OpenAI Client
# client = openai.OpenAI(
#     base_url=f"https://{location}-aiplatform.googleapis.com/v1/projects/{project_id}/locations/{location}/endpoints/openapi",
#     api_key=credentials.token,
# )
# start_time = time.time()
# response = client.chat.completions.create(
#     model="google/gemini-2.5-flash-preview-05-20",
#     reasoning_effort=None,
#     extra_body={"reasoning_effort": None},
#     messages=[
#         {
#             "role": "user",
#             "content": [{"type": "text", "text": "How are you?"}],
#         }
#     ],
# )
# end_time = time.time()
# print(f"Time taken: {end_time - start_time}")


# print(response)
