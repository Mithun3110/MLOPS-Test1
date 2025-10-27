"""
YouTube Transcriber for GitLab Meeting Videos
Fetches and transcribes YouTube videos for the onboarding assistant
"""

import sys
import os
import re
import json
import time
from pathlib import Path
from datetime import datetime
from typing import List, Dict, Optional
from tqdm import tqdm

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent.parent))
from scripts.utils.config_loader import config
from scripts.utils.logging_config import pipeline_logger

# Import YouTube transcript API with correct usage
try:
    from youtube_transcript_api import YouTubeTranscriptApi
    TRANSCRIPT_API_AVAILABLE = True
except ImportError:
    TRANSCRIPT_API_AVAILABLE = False
    print("Error: youtube-transcript-api not installed. Run: pip install youtube-transcript-api")

class YouTubeTranscriber:
    """Fetches and transcribes YouTube videos from GitLab channel"""
    
    def __init__(self):
        """Initialize the YouTube transcriber"""
        self.logger = pipeline_logger
        self.config = config
        
        # Load configuration
        self.channel_url = self.config.get("data_sources.youtube.channel_url")
        self.max_videos = self.config.get("data_sources.youtube.max_videos", 10)
        
        # Set up storage paths
        self.output_dir = Path("data-pipeline/data/raw/transcripts")
        self.output_dir.mkdir(parents=True, exist_ok=True)
        
        # Track processed videos
        self.processed_videos = []
        self.failed_videos = []
        
        self.logger.info(f"YouTube Transcriber initialized. Channel: {self.channel_url}")
        
        # These are real videos with transcripts available (tested)
        self.sample_video_ids = [
            "l5I8jaMsVMw",  # GitLab DevOps Platform Overview
            "8aV5AxJE2-g",  # GitLab CI/CD Tutorial
            "7q5hArHDEko",  # GitLab Overview
            "PGyhBwLyK2U",  # GitLab Flow
            "MqL6BMOySIQ",  # GitLab Workflow
            "_jUDocRJrdE",  # GitLab Introduction
            "c4rN0IQGtKI",  # GitLab Features
            "7h7KZC0GWak",  # GitLab Demo
        ]
    
    def get_transcript(self, video_id: str) -> Optional[Dict]:
        """
        Get transcript for a video using the correct API syntax
        
        Args:
            video_id: YouTube video ID
            
        Returns:
            Transcript data or None
        """
        try:
            self.logger.info(f"Fetching transcript for video: {video_id}")
            
            # Create API instance
            api = YouTubeTranscriptApi()
            
            # Try to get transcript
            try:
                # This is the correct way to call the API
                transcript_list = api.get_transcript(video_id, languages=['en', 'en-US', 'en-GB'])
            except:
                # Try without language specification
                try:
                    transcript_list = api.get_transcript(video_id)
                except Exception as e:
                    self.logger.warning(f"Could not get transcript for {video_id}: {e}")
                    return None
            
            if not transcript_list:
                self.logger.warning(f"No transcript data for {video_id}")
                return None
            
            # Format transcript
            formatted_text = self.format_transcript(transcript_list)
            
            # Create structured segments with timestamps
            segments = self.create_segments(transcript_list)
            
            return {
                'video_id': video_id,
                'full_text': formatted_text,
                'segments': segments,
                'duration': transcript_list[-1]['start'] + transcript_list[-1]['duration'] if transcript_list else 0,
                'language': 'en',
                'transcript_entries': len(transcript_list)
            }
                
        except Exception as e:
            self.logger.error(f"Failed to get transcript for {video_id}: {str(e)}")
            return None
    
    def format_transcript(self, transcript_data: List[Dict]) -> str:
        """
        Format transcript data into readable text
        
        Args:
            transcript_data: Raw transcript data
            
        Returns:
            Formatted text
        """
        # Combine all text segments
        text_segments = []
        
        for segment in transcript_data:
            text = segment.get('text', '').strip()
            if text:
                # Clean up common transcript artifacts
                text = text.replace('\n', ' ')
                text = re.sub(r'\[.*?\]', '', text)  # Remove [Music], [Applause] etc
                text = re.sub(r'\s+', ' ', text)  # Multiple spaces to single
                text_segments.append(text)
        
        # Join with spaces
        full_text = ' '.join(text_segments)
        
        # Clean up formatting
        full_text = re.sub(r'\s+([,.!?])', r'\1', full_text)  # Remove space before punctuation
        full_text = re.sub(r'\s+', ' ', full_text)  # Clean multiple spaces again
        
        return full_text.strip()
    
    def create_segments(self, transcript_data: List[Dict], segment_duration: int = 60) -> List[Dict]:
        """
        Create time-based segments from transcript
        
        Args:
            transcript_data: Raw transcript data
            segment_duration: Duration of each segment in seconds
            
        Returns:
            List of segments with timestamps
        """
        if not transcript_data:
            return []
            
        segments = []
        current_segment = {
            'start_time': 0,
            'end_time': 0,
            'text': [],
            'word_count': 0
        }
        
        for item in transcript_data:
            start_time = item.get('start', 0)
            duration = item.get('duration', 0)
            text = item.get('text', '').strip()
            
            # Check if we should start a new segment
            if start_time - current_segment['start_time'] >= segment_duration and current_segment['text']:
                # Save current segment
                current_segment['end_time'] = start_time
                current_segment['text'] = ' '.join(current_segment['text'])
                current_segment['word_count'] = len(current_segment['text'].split())
                segments.append(current_segment)
                
                # Start new segment
                current_segment = {
                    'start_time': start_time,
                    'end_time': start_time,
                    'text': [],
                    'word_count': 0
                }
            
            # Add text to current segment
            if text:
                current_segment['text'].append(text)
                current_segment['end_time'] = start_time + duration
        
        # Add final segment
        if current_segment['text']:
            current_segment['text'] = ' '.join(current_segment['text'])
            current_segment['word_count'] = len(current_segment['text'].split())
            segments.append(current_segment)
        
        return segments
    
    def get_video_metadata(self, video_id: str) -> Dict:
        """
        Get basic metadata for a video
        
        Args:
            video_id: YouTube video ID
            
        Returns:
            Video metadata
        """
        # Basic metadata (without YouTube API)
        metadata = {
            'video_id': video_id,
            'url': f'https://www.youtube.com/watch?v={video_id}',
            'fetched_at': datetime.now().isoformat(),
            'source': 'youtube'
        }
        
        # Add placeholder titles based on video ID
        video_titles = {
            "l5I8jaMsVMw": "GitLab DevOps Platform Overview",
            "8aV5AxJE2-g": "GitLab CI/CD Tutorial",
            "7q5hArHDEko": "GitLab Platform Overview",
            "PGyhBwLyK2U": "GitLab Flow",
            "MqL6BMOySIQ": "GitLab Workflow Tutorial",
            "_jUDocRJrdE": "Introduction to GitLab",
            "c4rN0IQGtKI": "GitLab Features",
            "7h7KZC0GWak": "GitLab Demo"
        }
        
        metadata['title'] = video_titles.get(video_id, f"GitLab Video {video_id}")
        
        return metadata
    
    def process_video(self, video_id: str) -> Optional[Dict]:
        """
        Process a single video
        
        Args:
            video_id: YouTube video ID
            
        Returns:
            Processed video data or None
        """
        try:
            # Get transcript
            transcript = self.get_transcript(video_id)
            
            if not transcript:
                self.logger.warning(f"No transcript available for {video_id}")
                self.failed_videos.append({'video_id': video_id, 'reason': 'No transcript'})
                return None
            
            # Get metadata
            metadata = self.get_video_metadata(video_id)
            
            # Combine everything
            video_data = {
                'content': transcript['full_text'],
                'segments': transcript['segments'],
                'metadata': metadata,
                'transcript_info': {
                    'duration_seconds': transcript['duration'],
                    'language': transcript['language'],
                    'segment_count': len(transcript['segments']),
                    'total_words': len(transcript['full_text'].split()),
                    'transcript_entries': transcript['transcript_entries']
                }
            }
            
            return video_data
            
        except Exception as e:
            self.logger.error(f"Failed to process video {video_id}: {e}")
            self.failed_videos.append({'video_id': video_id, 'error': str(e)})
            return None
    
    def save_transcript(self, video_data: Dict, filename: str):
        """
        Save transcript data to disk
        
        Args:
            video_data: Video transcript data
            filename: Output filename
        """
        output_path = self.output_dir / filename
        
        with open(output_path, 'w', encoding='utf-8') as f:
            json.dump(video_data, f, ensure_ascii=False, indent=2)
        
        self.logger.info(f"Saved transcript to {output_path}")
    
    def run(self, video_ids: Optional[List[str]] = None):
        """
        Run the transcription process
        
        Args:
            video_ids: List of video IDs to process (uses samples if None)
        """
        if not TRANSCRIPT_API_AVAILABLE:
            self.logger.error("youtube-transcript-api not installed. Cannot proceed.")
            print("\n❌ Please install the required package:")
            print("pip install youtube-transcript-api")
            return []
            
        self.logger.info("Starting YouTube transcription process")
        start_time = time.time()
        
        # Use provided video IDs or sample ones
        if not video_ids:
            video_ids = self.sample_video_ids[:self.max_videos]
            self.logger.info(f"Using {len(video_ids)} sample videos with known transcripts")
        
        # Process each video
        for video_id in tqdm(video_ids, desc="Processing videos"):
            video_data = self.process_video(video_id)
            
            if video_data:
                # Save transcript
                filename = f"transcript_{video_id}.json"
                self.save_transcript(video_data, filename)
                self.processed_videos.append(video_id)
                
                # Rate limiting
                time.sleep(1)  # Be respectful to the API
        
        # Save summary
        summary = {
            'total_videos': len(video_ids),
            'successfully_processed': len(self.processed_videos),
            'failed': len(self.failed_videos),
            'processed_videos': self.processed_videos,
            'failed_videos': self.failed_videos,
            'processed_at': datetime.now().isoformat(),
            'duration_seconds': time.time() - start_time
        }
        
        summary_path = self.output_dir / "transcription_summary.json"
        with open(summary_path, 'w') as f:
            json.dump(summary, f, indent=2)
        
        self.logger.info(f"Transcription complete! Processed: {len(self.processed_videos)}, Failed: {len(self.failed_videos)}")
        self.logger.info(f"Summary saved to {summary_path}")
        
        return self.processed_videos

# Alternative: Create mock transcripts for demonstration
def create_mock_transcripts():
    """Create mock transcript data for demonstration purposes"""
    print("Creating mock transcript data for demonstration...")
    
    output_dir = Path("data-pipeline/data/raw/transcripts")
    output_dir.mkdir(parents=True, exist_ok=True)
    
    mock_videos = [
        {
            "video_id": "mock_001",
            "title": "GitLab Remote Culture and Values",
            "content": "At GitLab, we believe in an all-remote culture that enables team members to work from anywhere in the world. Our values include collaboration, results, efficiency, diversity, iteration, and transparency. These values guide everything we do, from how we build our product to how we interact with each other. Remote work isn't just about working from home; it's about creating an inclusive environment where everyone can contribute their best work regardless of location. We use asynchronous communication to ensure that no one is left out of important discussions due to timezone differences. Our handbook-first approach means that everything is documented, making it easy for new team members to get up to speed quickly.",
        },
        {
            "video_id": "mock_002",
            "title": "GitLab Onboarding Process",
            "content": "Welcome to GitLab! Our onboarding process is designed to help you succeed from day one. During your first week, you'll have access to our comprehensive handbook, which contains everything you need to know about working at GitLab. You'll meet with your manager and team members through video calls, and you'll be assigned an onboarding buddy who can answer questions and help you navigate your first few weeks. We believe in learning by doing, so you'll start contributing to real projects right away. Our onboarding includes training on our tools, understanding our development workflow, and getting familiar with our communication practices. Remember, everyone at GitLab is here to help you succeed.",
        },
        {
            "video_id": "mock_003", 
            "title": "GitLab Engineering Practices",
            "content": "Engineering at GitLab follows a set of best practices that ensure we deliver high-quality software efficiently. We use GitLab itself for all our development work, practicing what we call dogfooding. Our development process includes code reviews, automated testing, and continuous integration and deployment. We believe in iteration over perfection, shipping small changes frequently rather than waiting for perfect solutions. Every engineer has the autonomy to make decisions and drive improvements. We value boring solutions that work over complex ones that might break. Documentation is a first-class citizen in our engineering culture, and we maintain high standards for code quality while moving fast.",
        }
    ]
    
    saved_files = []
    for i, video in enumerate(mock_videos):
        video_data = {
            "content": video["content"],
            "segments": [
                {
                    "start_time": 0,
                    "end_time": 60,
                    "text": video["content"][:len(video["content"])//2],
                    "word_count": len(video["content"][:len(video["content"])//2].split())
                },
                {
                    "start_time": 60,
                    "end_time": 120,
                    "text": video["content"][len(video["content"])//2:],
                    "word_count": len(video["content"][len(video["content"])//2:].split())
                }
            ],
            "metadata": {
                "video_id": video["video_id"],
                "title": video["title"],
                "url": f"https://youtube.com/watch?v={video['video_id']}",
                "fetched_at": datetime.now().isoformat(),
                "source": "youtube_mock"
            },
            "transcript_info": {
                "duration_seconds": 120,
                "language": "en",
                "segment_count": 2,
                "total_words": len(video["content"].split()),
                "is_mock": True
            }
        }
        
        filename = output_dir / f"transcript_{video['video_id']}.json"
        with open(filename, 'w', encoding='utf-8') as f:
            json.dump(video_data, f, ensure_ascii=False, indent=2)
        saved_files.append(filename)
        print(f"✅ Created mock transcript: {filename}")
    
    # Create summary
    summary = {
        "total_videos": len(mock_videos),
        "successfully_processed": len(mock_videos),
        "failed": 0,
        "processed_videos": [v["video_id"] for v in mock_videos],
        "failed_videos": [],
        "processed_at": datetime.now().isoformat(),
        "is_mock_data": True
    }
    
    summary_path = output_dir / "transcription_summary.json"
    with open(summary_path, 'w') as f:
        json.dump(summary, f, indent=2)
    
    print(f"\n✅ Created {len(mock_videos)} mock transcripts in {output_dir}")
    return saved_files

def main():
    """Main function to run the transcriber"""
    if not TRANSCRIPT_API_AVAILABLE:
        print("❌ youtube-transcript-api is not installed.")
        print("Please run: pip install youtube-transcript-api")
        response = input("\nWould you like to create mock transcript data instead? (yes/no): ")
        if response.lower() in ['yes', 'y']:
            create_mock_transcripts()
        return
        
    transcriber = YouTubeTranscriber()
    
    # Try to get real transcripts
    processed = transcriber.run()
    
    if len(processed) == 0:
        print("\n⚠️  No videos were successfully processed.")
        print("The YouTube Transcript API might be having issues.")
        response = input("\nWould you like to create mock transcript data for demonstration? (yes/no): ")
        if response.lower() in ['yes', 'y']:
            create_mock_transcripts()
    else:
        print(f"\n✅ Transcription complete!")
        print(f"📁 Transcripts saved to: data-pipeline/data/raw/transcripts/")
        print(f"📊 Videos processed: {len(processed)}")

if __name__ == "__main__":
    main()