FROM python:3.12-bullseye


WORKDIR /app


COPY examples/plivo-chatbot/requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt


COPY dist ./dist


RUN pip install --no-cache-dir ./dist/*.whl


COPY examples/plivo-chatbot/ .


EXPOSE 8765

CMD ["python", "server.py"]