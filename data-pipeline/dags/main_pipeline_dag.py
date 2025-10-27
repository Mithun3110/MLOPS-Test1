"""
Main Data Pipeline DAG for Intelligent Onboarding Assistant
Orchestrates the entire data pipeline from ingestion to validation
"""

from datetime import datetime, timedelta
from pathlib import Path
import sys

# Airflow imports
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.task_group import TaskGroup
from airflow.models import Variable
from airflow.utils.dates import days_ago

# Add scripts to path
sys.path.insert(0, '/opt/airflow/scripts')

# Default arguments for the DAG
default_args = {
    'owner': 'Team13',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email': ['team13@example.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=2),
}

# Create DAG
dag = DAG(
    'onboarding_data_pipeline',
    default_args=default_args,
    description='Complete data pipeline for Intelligent Onboarding Assistant',
    schedule_interval='@weekly',  # Run weekly
    catchup=False,
    tags=['onboarding', 'data-pipeline', 'mlops'],
    max_active_runs=1,
)

# Python callable functions for each task
def check_environment(**context):
    """Check if environment is properly set up"""
    import os
    from pathlib import Path
    
    print("Checking environment setup...")
    
    # Check directories
    required_dirs = [
        'data/raw',
        'data/processed/cleaned',
        'data/processed/chunked',
        'data/curated',
        'logs/pipeline'
    ]
    
    base_path = Path('/opt/airflow')
    for dir_path in required_dirs:
        full_path = base_path / dir_path
        if not full_path.exists():
            full_path.mkdir(parents=True, exist_ok=True)
            print(f"Created directory: {full_path}")
        else:
            print(f"✓ Directory exists: {full_path}")
    
    # Check for config file
    config_path = base_path / 'configs' / 'pipeline_config.yaml'
    if config_path.exists():
        print(f"✓ Config file found: {config_path}")
    else:
        raise FileNotFoundError(f"Config file not found: {config_path}")
    
    print("Environment check complete!")
    return "environment_ready"

def ingest_gitlab_handbook(**context):
    """Run GitLab handbook scraper"""
    from scripts.ingestion.gitlab_scraper import GitLabHandbookScraper
    
    print("Starting GitLab handbook ingestion...")
    scraper = GitLabHandbookScraper()
    documents = scraper.run(max_pages_per_section=5)
    
    # Push to XCom for next tasks
    context['task_instance'].xcom_push(key='gitlab_docs_count', value=len(documents))
    print(f"Ingested {len(documents)} GitLab handbook pages")
    return f"gitlab_ingested_{len(documents)}"

def ingest_youtube_transcripts(**context):
    """Run YouTube transcript fetcher"""
    from scripts.ingestion.youtube_transcriber import YouTubeTranscriber
    
    print("Starting YouTube transcript ingestion...")
    transcriber = YouTubeTranscriber()
    processed = transcriber.run()
    
    # Push to XCom
    context['task_instance'].xcom_push(key='youtube_count', value=len(processed))
    print(f"Processed {len(processed)} YouTube videos")
    return f"youtube_ingested_{len(processed)}"

def ingest_blog_posts(**context):
    """Run blog post fetcher"""
    from scripts.ingestion.blog_fetcher import BlogFetcher
    
    print("Starting blog post ingestion...")
    fetcher = BlogFetcher()
    processed = fetcher.run()
    
    # Push to XCom
    context['task_instance'].xcom_push(key='blog_count', value=len(processed))
    print(f"Fetched {len(processed)} blog posts")
    return f"blogs_ingested_{len(processed)}"

def clean_all_text(**context):
    """Clean all ingested text data"""
    from scripts.preprocessing.text_cleaner import TextCleaner
    
    print("Starting text cleaning...")
    cleaner = TextCleaner()
    processed_docs = cleaner.process_all_handbook_documents()
    
    # TODO: Add cleaning for transcripts and blogs
    # For now, focusing on handbook documents
    
    context['task_instance'].xcom_push(key='cleaned_count', value=len(processed_docs))
    print(f"Cleaned {len(processed_docs)} documents")
    return f"cleaned_{len(processed_docs)}"

def chunk_documents(**context):
    """Chunk all cleaned documents"""
    from scripts.preprocessing.chunking_strategy import TextChunker
    
    print("Starting document chunking...")
    chunker = TextChunker()
    chunks = chunker.process_all_documents()
    
    context['task_instance'].xcom_push(key='chunks_count', value=len(chunks))
    print(f"Created {len(chunks)} chunks")
    return f"chunked_{len(chunks)}"

def validate_schema(**context):
    """Validate data schema"""
    import json
    from pathlib import Path
    
    print("Validating data schema...")
    
    # Check if required fields exist in processed data
    chunked_dir = Path('/opt/airflow/data/processed/chunked')
    
    if not chunked_dir.exists():
        raise ValueError("Chunked data directory not found")
    
    json_files = list(chunked_dir.glob('*.json'))
    
    valid_count = 0
    invalid_count = 0
    
    required_fields = ['content', 'metadata']
    
    for json_file in json_files:
        try:
            with open(json_file, 'r') as f:
                data = json.load(f)
                
            # Check if it's a list of chunks
            if isinstance(data, list):
                for chunk in data:
                    if all(field in chunk for field in required_fields):
                        valid_count += 1
                    else:
                        invalid_count += 1
            else:
                if all(field in data for field in required_fields):
                    valid_count += 1
                else:
                    invalid_count += 1
                    
        except Exception as e:
            print(f"Error validating {json_file}: {e}")
            invalid_count += 1
    
    print(f"Schema validation complete: {valid_count} valid, {invalid_count} invalid")
    
    if invalid_count > valid_count:
        raise ValueError(f"Too many invalid documents: {invalid_count}/{valid_count + invalid_count}")
    
    return f"validated_{valid_count}"

def detect_anomalies(**context):
    """Detect anomalies in the data"""
    import json
    from pathlib import Path
    
    print("Detecting data anomalies...")
    
    anomalies = []
    
    # Check for empty content
    processed_dir = Path('/opt/airflow/data/processed/chunked')
    for json_file in processed_dir.glob('*.json'):
        try:
            with open(json_file, 'r') as f:
                data = json.load(f)
            
            if isinstance(data, list):
                for i, chunk in enumerate(data):
                    if not chunk.get('content', '').strip():
                        anomalies.append(f"Empty content in {json_file.name} chunk {i}")
            else:
                if not data.get('content', '').strip():
                    anomalies.append(f"Empty content in {json_file.name}")
                    
        except Exception as e:
            anomalies.append(f"Error reading {json_file.name}: {e}")
    
    # Save anomaly report
    report_path = Path('/opt/airflow/data/anomaly_report.json')
    with open(report_path, 'w') as f:
        json.dump({
            'anomalies': anomalies,
            'count': len(anomalies),
            'timestamp': datetime.now().isoformat()
        }, f, indent=2)
    
    print(f"Found {len(anomalies)} anomalies")
    return f"anomalies_{len(anomalies)}"

def generate_statistics(**context):
    """Generate pipeline statistics"""
    import json
    from pathlib import Path
    
    print("Generating pipeline statistics...")
    
    # Gather statistics from XCom
    ti = context['task_instance']
    
    stats = {
        'ingestion': {
            'gitlab_docs': ti.xcom_pull(task_ids='ingest_gitlab', key='gitlab_docs_count') or 0,
            'youtube_videos': ti.xcom_pull(task_ids='ingest_youtube', key='youtube_count') or 0,
            'blog_posts': ti.xcom_pull(task_ids='ingest_blogs', key='blog_count') or 0,
        },
        'preprocessing': {
            'cleaned_documents': ti.xcom_pull(task_ids='clean_text', key='cleaned_count') or 0,
            'chunks_created': ti.xcom_pull(task_ids='chunk_documents', key='chunks_count') or 0,
        },
        'timestamp': datetime.now().isoformat(),
        'dag_run_id': context['dag_run'].run_id,
    }
    
    # Calculate totals
    stats['totals'] = {
        'total_ingested': sum(stats['ingestion'].values()),
        'total_processed': stats['preprocessing']['chunks_created']
    }
    
    # Save statistics
    stats_path = Path('/opt/airflow/data/pipeline_statistics.json')
    with open(stats_path, 'w') as f:
        json.dump(stats, f, indent=2)
    
    print(f"Pipeline statistics saved to {stats_path}")
    print(json.dumps(stats, indent=2))
    return "statistics_generated"

def dvc_commit(**context):
    """Commit data changes to DVC"""
    print("Committing to DVC...")
    
    # This would normally run DVC commands
    # For now, we'll simulate it
    print("DVC commit simulated (would run 'dvc add' and 'dvc push')")
    return "dvc_committed"

# Define tasks
with dag:
    # Start task
    start = DummyOperator(task_id='start')
    
    # Environment check
    check_env = PythonOperator(
        task_id='check_environment',
        python_callable=check_environment,
        provide_context=True,
    )
    
    # Ingestion task group
    with TaskGroup('ingestion_tasks') as ingestion_group:
        ingest_gitlab = PythonOperator(
            task_id='ingest_gitlab',
            python_callable=ingest_gitlab_handbook,
            provide_context=True,
        )
        
        ingest_youtube = PythonOperator(
            task_id='ingest_youtube',
            python_callable=ingest_youtube_transcripts,
            provide_context=True,
        )
        
        ingest_blogs = PythonOperator(
            task_id='ingest_blogs',
            python_callable=ingest_blog_posts,
            provide_context=True,
        )
        
        # Ingestion tasks can run in parallel
        [ingest_gitlab, ingest_youtube, ingest_blogs]
    
    # Preprocessing task group
    with TaskGroup('preprocessing_tasks') as preprocessing_group:
        clean_text = PythonOperator(
            task_id='clean_text',
            python_callable=clean_all_text,
            provide_context=True,
        )
        
        chunk_docs = PythonOperator(
            task_id='chunk_documents',
            python_callable=chunk_documents,
            provide_context=True,
        )
        
        # Cleaning must happen before chunking
        clean_text >> chunk_docs
    
    # Validation task group
    with TaskGroup('validation_tasks') as validation_group:
        validate = PythonOperator(
            task_id='validate_schema',
            python_callable=validate_schema,
            provide_context=True,
        )
        
        detect_anom = PythonOperator(
            task_id='detect_anomalies',
            python_callable=detect_anomalies,
            provide_context=True,
        )
        
        # Validation tasks can run in parallel
        [validate, detect_anom]
    
    # Statistics generation
    generate_stats = PythonOperator(
        task_id='generate_statistics',
        python_callable=generate_statistics,
        provide_context=True,
    )
    
    # DVC versioning
    dvc_version = PythonOperator(
        task_id='dvc_commit',
        python_callable=dvc_commit,
        provide_context=True,
    )
    
    # End task
    end = DummyOperator(task_id='end')
    
    # Define dependencies
    start >> check_env >> ingestion_group >> preprocessing_group >> validation_group >> generate_stats >> dvc_version >> end

# Add documentation
dag.doc_md = """
# Intelligent Onboarding Assistant Data Pipeline

This DAG orchestrates the complete data pipeline for the onboarding assistant.

## Pipeline Stages:
1. **Environment Check**: Validates setup
2. **Data Ingestion**: Fetches data from GitLab, YouTube, and blogs
3. **Preprocessing**: Cleans and chunks documents
4. **Validation**: Schema validation and anomaly detection
5. **Statistics**: Generates pipeline metrics
6. **Versioning**: Commits to DVC

## Schedule: 
Runs weekly to update the knowledge base

## Owner: 
Team 13
"""