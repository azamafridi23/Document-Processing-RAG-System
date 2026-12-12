# Agentic RAG System for Document Intelligence

An agentic RAG system for question answering over company documents stored in Google Drive. A scheduled pipeline keeps a PostgreSQL/`pgvector` store in sync with Google Drive, and a tool-calling LangChain agent answers questions through a Streamlit chat app, SMS and automatic Gmail replies.

## Features

- **Tool-calling agent**: a LangChain agent (GPT-4o) that turns a question into a search query, calls a document search tool and answers from the retrieved text. Answers can include relevant images from the documents.
- **Two-way retrieval**: combines LLM-based file selection (from file names) with dense vector search (`text-embedding-3-large`, `pgvector`), then removes duplicates.
- **Incremental Google Drive sync**: every 12 hours, new and updated files are processed, and files deleted from Drive are removed from the vector store and S3.
- **Multimodal document processing**: text-only files are split into overlapping chunks. For files that contain images, a multimodal LLM summarizes the document and describes each image, and the images are stored in AWS S3.
- **Evaluation**: a RAGAS script measures faithfulness, answer relevancy, context precision and context recall.

Supported files are PDF, DOCX and Google Docs, up to 50 MB. Gmail and SMS are used only to receive questions and send answers; they are not document sources.

## Architecture

```mermaid
flowchart TD
  subgraph Interfaces["Interfaces"]
    A1["Streamlit UI"]
    A2["SMS (Twilio webhook)"]
    A3["Gmail auto-reply"]
  end

  subgraph App["Application"]
    B1["FastAPI app"]
    B2["RAG agent<br/>LangChain + GPT-4o"]
    B3["Celery Beat"]
    B4["Celery worker<br/>Ingestion pipeline"]
    B5["Redis broker"]
  end

  subgraph Stores["Data stores"]
    C1[("PostgreSQL + pgvector")]
    C2[("AWS S3<br/>Extracted images")]
  end

  D1["Google Drive"]
  D2["OpenAI API"]

  A1 --> B2
  A2 --> B1
  A3 <--> B1
  B1 --> B2
  B2 <--> C1
  B2 <--> D2
  B3 -->|every 12 hours| B5
  B5 --> B4
  D1 --> B4
  B4 <--> D2
  B4 --> C1
  B4 --> C2
```

## Project Structure

```
├── main.py                   # FastAPI application
├── app/
│   ├── api/                  # Health check endpoint
│   ├── core/                 # Settings, Celery app and schedule
│   ├── data_ingestion/       # Google Drive ingestion pipeline
│   ├── database/             # pgvector access and table setup
│   ├── evaluation/           # RAGAS evaluation script and example test set
│   ├── reports/              # Report of files that were not processed
│   ├── services/             # Agent, document analysis, Gmail, Drive, S3, Twilio
│   ├── streamlit_app/        # Chat interface
│   └── tasks/                # Celery tasks
├── example.env               # Example environment variables
├── Dockerfile
├── supervisord.conf          # Runs Redis, FastAPI, Celery and Flower in the container
└── pyproject.toml            # Poetry dependencies
```

`app/services/agent_service.py` is the agent used by all interfaces. `agent_service2.py` is an experimental version with LLM query rewriting and RankLLM reranking. It is not connected to the app and also needs the `rank_llm` package.

## Setup

You need Python 3.10+, [Poetry](https://python-poetry.org/), Redis, a PostgreSQL database with the `pgvector` extension available, an OpenAI API key, an S3 bucket and a Google Cloud OAuth client with the Drive and Gmail APIs enabled. Twilio is only needed for real SMS messages.

1. **Install dependencies**
   ```bash
   poetry install
   ```

2. **Set the environment variables**
   ```bash
   cp example.env .env
   # Edit .env with your own values
   ```

3. **Add Google credentials**: save your OAuth client file as `credentials.json` in the project root. The first run opens a browser window to sign in and saves `token.json`.

4. **Choose what to ingest**: set your shared drive names in `SHARED_DRIVE_NAMES` in `app/data_ingestion/google_drive/pipeline.py`, and your company description and glossary in `app/services/agent_service.py`.

5. **Allow senders**: the app only answers approved contacts. Add email addresses to the `senders` table and phone numbers to the `sms_senders` table.

## Running

```bash
# API, SMS webhook and Gmail polling (set GMAIL_POLLING_ENABLED=true to enable replies)
poetry run uvicorn main:app --reload

# Celery worker and 12-hour ingestion schedule, in separate terminals
poetry run celery -A app.core.celery_app worker --loglevel=info
poetry run celery -A app.core.celery_beat_schedule beat --loglevel=info

# Chat interface
poetry run streamlit run app/streamlit_app/chatbot_app.py

# Run the ingestion pipeline once, without waiting for the schedule
poetry run python app/data_ingestion/google_drive/pipeline.py
```

- API documentation: http://localhost:8000/docs
- Streamlit chat: http://localhost:8501

### Docker

The container runs Redis, FastAPI, the Celery worker and scheduler, and Flower. PostgreSQL and Streamlit run separately. Create `token.json` locally first, because the container cannot open a browser to sign in.

```bash
docker build -t document-rag-system .

docker run -d --name document-system \
  --env-file .env \
  -v "$(pwd)/credentials.json:/app/credentials.json" \
  -v "$(pwd)/token.json:/app/token.json" \
  -p 8000:8000 -p 5555:5555 \
  document-rag-system
```

If PostgreSQL runs on your own machine, use `host.docker.internal` instead of `localhost` in `DATABASE_URL`. The Flower dashboard is at http://localhost:5555, using the login set in `FLOWER_BASIC_AUTH`.

## Evaluation with RAGAS

The script evaluates the core pipeline (top-3 vector retrieval and GPT-4o generation), not the full agent.

```bash
cp app/evaluation/testset.example.json app/evaluation/testset.json
# Edit testset.json with questions and reference answers about your own documents
poetry install --extras evaluation
poetry run python app/evaluation/rag_ragas.py
```
