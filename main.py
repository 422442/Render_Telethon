import asyncio
import os
import re
import cv2
import time
import json
import sys
import shutil
import logging
import smtplib
from email.message import EmailMessage
from telethon.sync import TelegramClient
from telethon.tl.types import DocumentAttributeVideo
from telethon.errors import FloodWaitError
from hachoir.parser import createParser
from hachoir.metadata import extractMetadata
from dotenv import load_dotenv

# --- Basic Setup ---
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - [%(name)s] - %(message)s')
log = logging.getLogger("TelegramManager")
load_dotenv() # Load .env file for local testing

# --- Global Config ---
CONFIG = {}
SMTP_SETTINGS = {}

# --- Render Persistent Disk Path ---
# Render mounts disks at /var/data. We'll store sessions and progress there.
# For local testing, it will just use a folder named 'persistent_data'
PERSISTENT_DATA_PATH = os.environ.get('RENDER_DISK_MOUNT_PATH', 'persistent_data')


# =============================================================================
# ★ 1. SMTP EMAILER MODULE ★
# =============================================================================
def send_email(subject, body):
    """Sends a notification email."""
    try:
        if not SMTP_SETTINGS.get('recipient_email'):
            log.warning(f"[Email] Skipping email: 'recipient_email' not set in config.json")
            return

        sender_email = os.environ.get(SMTP_SETTINGS['sender_email_env_var'])
        sender_pass = os.environ.get(SMTP_SETTINGS['sender_pass_env_var'])
        
        if not all([sender_email, sender_pass]):
            log.error("[Email] Failed to send: SENDER_EMAIL or SENDER_PASS not found in environment variables.")
            return

        msg = EmailMessage()
        msg.set_content(body)
        msg['Subject'] = subject
        msg['From'] = sender_email
        msg['To'] = SMTP_SETTINGS['recipient_email']

        with smtplib.SMTP(SMTP_SETTINGS['smtp_server'], SMTP_SETTINGS['smtp_port']) as server:
            server.starttls()
            server.login(sender_email, sender_pass)
            server.send_message(msg)
        log.info(f"[Email] Successfully sent email for: {subject}")

    except Exception as e:
        log.error(f"[Email] FAILED to send email. Error: {e}")


# =============================================================================
# ★ 2. CORE LOGIC (FROM YOUR NOTEBOOK, REFACTORED) ★
# =============================================================================

# --- Checkpointing Functions ---
def get_progress_path(filename):
    """Returns the full path for a progress file."""
    return os.path.join(PERSISTENT_DATA_PATH, filename)

def save_progress(progress_file_path, file_index):
    try:
        with open(progress_file_path, 'w') as f:
            json.dump({'last_completed_index': file_index}, f)
    except Exception as e:
        log.warning(f"Could not save progress to {progress_file_path}: {e}")

def load_progress(progress_file_path):
    if not os.path.exists(progress_file_path):
        return -1
    try:
        with open(progress_file_path, 'r') as f:
            data = json.load(f)
            return data.get('last_completed_index', -1)
    except Exception:
        return -1

def clear_progress(progress_file_path):
    try:
        if os.path.exists(progress_file_path):
            os.remove(progress_file_path)
    except Exception as e:
        log.warning(f"Could not clear progress file {progress_file_path}: {e}")

# --- Progress Callback Helper ---
def format_speed(speed_bytes_per_sec):
    if speed_bytes_per_sec < 1024:
        return f"{speed_bytes_per_sec:.2f} B/s"
    elif speed_bytes_per_sec < 1024 * 1024:
        return f"{speed_bytes_per_sec / 1024:.2f} KB/s"
    else:
        return f"{speed_bytes_per_sec / (1024 * 1024):.2f} MB/s"

class ProgressTracker:
    """A simple class to track progress for multiple concurrent tasks."""
    def __init__(self, task_name):
        self.task_name = task_name
        self.start_time = time.time()
        self.last_update_time = self.start_time
        self.last_transferred = 0
        self.log_prefix = f"[{self.task_name}]"

    def callback(self, current, total):
        now = time.time()
        percentage = (current / total) * 100
        bar = '█' * int(percentage // 5) + '-' * (20 - int(percentage // 5))

        time_delta = now - self.last_update_time
        bytes_delta = current - self.last_transferred
        speed = (bytes_delta / time_delta) if time_delta > 0 else 0
        speed_str = format_speed(speed)

        self.last_update_time = now
        self.last_transferred = current
        
        print(f'\r{self.log_prefix:<15} |{bar}| {percentage:.1f}% ({current/1024/1024:.2f}/{total/1024/1024:.2f} MB) @ {speed_str:<10}', end='')

        if current == total:
            print() # Newline on completion
            elapsed_time = now - self.start_time
            log.info(f"{self.log_prefix} Completed in {elapsed_time:.2f} seconds.")


# --- Producer-Consumer Functions (The "Job") ---
# NOTE: These are now part of the JobWorker class

class JobWorker:
    """Manages a single job (Source -> Target) for a single session."""
    
    def __init__(self, client, job_config, job_logger):
        self.client = client
        self.job_config = job_config
        self.log = job_logger
        
        self.source_link = job_config['source_link']
        self.target_link = job_config['target_link']
        self.progress_file_path = get_progress_path(job_config['progress_file'])
        
        # Job settings
        self.retry_attempts = 3
        self.retry_sleep = 5
        self.sleep_between_uploads = 3

        # Local state
        self.download_path = "downloads" # Local temp download dir
        self.stop_flag = asyncio.Event()
        self.file_queue = asyncio.Queue(maxsize=1)
        self.links = []
        self.total_files = 0
        self.parsed_target_chat = None
        self.parsed_target_topic = None

    async def run(self):
        """Main execution flow for this job."""
        log_prefix = f"[{self.job_config['job_name']}]"
        self.log.info(f"{log_prefix} Starting job...")
        
        try:
            # 1. Ensure local download dir exists
            os.makedirs(self.download_path, exist_ok=True)
            
            # 2. Parse Target
            if not await self.parse_target():
                return # Error already logged

            # 3. Fetch all links from source
            if not await self.fetch_links():
                return # Error already logged

            # 4. Load progress and set start index
            last_completed_index = load_progress(self.progress_file_path)
            start_index = last_completed_index + 1
            
            if start_index >= self.total_files:
                self.log.info(f"{log_prefix} All files are already processed. Job complete.")
                clear_progress(self.progress_file_path) # Clean up
                return True # Signal success

            self.log.info(f"{log_prefix} Resuming from File #{start_index + 1} of {self.total_files} (Index {start_index}).")
            
            # 5. Start Producer-Consumer tasks
            downloader = asyncio.create_task(
                self.downloader_task(start_index)
            )
            uploader = asyncio.create_task(
                self.uploader_task()
            )

            # Wait for both to complete
            await asyncio.gather(downloader, uploader)
            
            # 6. Final check
            if not self.stop_flag.is_set():
                self.log.info(f"{log_prefix} 🎉 Successfully processed all files. Job complete.")
                clear_progress(self.progress_file_path)
                return True # Signal success
            else:
                self.log.error(f"{log_prefix} 🛑 Job stopped due to a fatal error.")
                return False

        except Exception as e:
            self.log.error(f"{log_prefix} ❌ An unhandled exception occurred: {e}", exc_info=True)
            self.stop_flag.set() # Stop all related tasks
            return False
        finally:
            # 7. Cleanup local download directory
            if os.path.exists(self.download_path):
                shutil.rmtree(self.download_path)
            self.log.info(f"{log_prefix} Cleaned up local download directory.")

    async def parse_target(self):
        """Parses the target_link into chat_id and topic_id."""
        match = re.match(r'https://t.me/(c/)?([\\w\\d_]+)/(\\d+)', self.target_link)
        if not match:
            self.log.error(f"Invalid TARGET_TOPIC_LINK format: {self.target_link}")
            return False
        
        is_private = match.group(1)
        chat_id_str = match.group(2)
        topic_id_str = match.group(3)
        self.parsed_target_chat = int(f"-100{chat_id_str}") if is_private else chat_id_str
        self.parsed_target_topic = int(topic_id_str)
        self.log.info(f"Target set: Chat={self.parsed_target_chat} | Topic={self.parsed_target_topic}")
        return True

    async def fetch_links(self):
        """Fetches all media links from the source topic."""
        self.log.info(f"Fetching all links from SOURCE: {self.source_link}")
        self.links = []
        try:
            private_match = re.match(r'https://t.me/c/(\\d+)/(\\d+)', self.source_link)
            if private_match:
                chat_id = int(private_match.group(1))
                group_entity = int(f"-100{chat_id}")
                topic_id = int(private_match.group(2))
                group_url_part = f"c/{chat_id}"
            else:
                public_match = re.match(r'https://t.me/([\\w\\d_]+)/(\\d+)', self.source_link)
                if not public_match:
                    self.log.error(f"Invalid SOURCE_TOPIC_LINK format: {self.source_link}")
                    return False
                group_entity = public_match.group(1)
                topic_id = int(public_match.group(2))
                group_url_part = group_entity

            self.log.info(f"Fetching messages... (Source: {group_entity}, Topic: {topic_id})")
            async for message in self.client.iter_messages(group_entity, reply_to=topic_id, reverse=True):
                if message.file:
                    link = f"https://t.me/{group_url_part}/{topic_id}/{message.id}"
                    self.links.append(link)
                    print(f"\rFound {len(self.links)} matching links...", end="", flush=True)
            
            print() # Newline
            self.total_files = len(self.links)
            self.log.info(f"✅ Found {self.total_files} total files to process.")
            
            if not self.links:
                self.log.warning("No media files were found in the source. Job finished.")
                return True # Not a failure, just no work
            return True

        except Exception as e:
            self.log.error(f"Error fetching links from source: {e}", exc_info=True)
            return False

    async def downloader_task(self, start_index):
        """The 'Producer' task. Downloads files sequentially."""
        log_prefix = f"[{self.job_config['job_name']}-DL]"
        
        for i in range(start_index, self.total_files):
            if self.stop_flag.is_set():
                self.log.info(f"{log_prefix} Stop signal received. Exiting.")
                break

            link = self.links[i]
            self.log.info(f"{log_prefix} Requesting File {i + 1} of {self.total_files} (Index {i})")
            
            file_info = await self.download_file(link, i)

            if file_info is None:
                self.log.error(f"{log_prefix} FATAL: Download failed for {link}. Stopping all tasks.")
                self.stop_flag.set()
                break

            await self.file_queue.put(file_info)

        await self.file_queue.put(None) # Signal 'Done'

    async def uploader_task(self):
        """The 'Consumer' task. Uploads files from the queue."""
        log_prefix = f"[{self.job_config['job_name']}-UL]"
        
        while not self.stop_flag.is_set():
            file_info = await self.file_queue.get()

            if file_info is None:
                self.log.info(f"{log_prefix} Received 'Done' signal.")
                break # All files processed

            i = file_info["index"]
            self.log.info(f"{log_prefix} Processing File {i + 1} of {self.total_files} (Index {i})")
            
            upload_success = await self.upload_file(file_info)

            if not upload_success:
                self.log.error(f"{log_prefix} FATAL: Upload failed for file {i+1}. Stopping all tasks.")
                self.stop_flag.set()
                break

            # ★ CRITICAL CHECKPOINT ★
            save_progress(self.progress_file_path, i) # Save the index we just finished
            self.log.info(f"{log_prefix} Progress saved. Completed index {i}.")

            self.log.info(f"{log_prefix} Sleeping for {self.sleep_between_uploads}s...")
            await asyncio.sleep(self.sleep_between_uploads)

        if self.stop_flag.is_set():
            self.log.info(f"{log_prefix} Stop signal received. Exiting.")

    async def download_file(self, link, index):
        """Downloads a single file with retries."""
        log_prefix = f"[{self.job_config['job_name']}-DL {index+1}]"
        
        for attempt in range(self.retry_attempts):
            if self.stop_flag.is_set():
                return None
            try:
                match = re.match(r'https://t.me/(c/)?([\\w\\d_]+)/(\\d+)(?:/(\\d+))?', link)
                is_private = match.group(1)
                chat_id = int(f"-100{match.group(2)}") if is_private else match.group(2)
                msg_id = int(match.group(4) or match.group(3))

                message = await self.client.get_messages(chat_id, ids=msg_id)

                if not (message and message.media and hasattr(message, 'file')):
                    self.log.warning(f"{log_prefix} No media found in link {index+1}. Skipping.")
                    return {"path": None, "skipped": True} # Special case for uploader

                original_filename = message.file.name or "download"
                original_caption = message.text or original_filename
                file_path = os.path.join(self.download_path, f"job_{self.job_config['job_name']}_{index}_{original_filename}")

                self.log.info(f"{log_prefix} Starting download for: {original_filename}")
                tracker = ProgressTracker(f"DL [{index+1}]")
                
                downloaded_file = await self.client.download_media(
                    message.media, file=file_path,
                    progress_callback=tracker.callback
                )

                return {
                    "path": downloaded_file,
                    "original_caption": original_caption,
                    "original_filename": original_filename,
                    "mime_type": message.file.mime_type,
                    "index": index
                }

            except FloodWaitError as e:
                self.log.warning(f"{log_prefix} Flood wait error: {e}. Sleeping for {e.seconds + 5}s")
                await asyncio.sleep(e.seconds + 5)
            except Exception as e:
                self.log.error(f"{log_prefix} Error (Attempt {attempt+1}/{self.retry_attempts}): {e}")
                if attempt < self.retry_attempts - 1:
                    await asyncio.sleep(self.retry_sleep)
                else:
                    self.log.error(f"{log_prefix} Failed to download after {self.retry_attempts} attempts.")
                    return None
        return None

    async def upload_file(self, file_info):
        """Uploads a single file with retries."""
        if file_info.get("skipped"):
            self.log.info(f"[UL {file_info['index']+1}] Skipping file (no media found).")
            return True # Not a failure, just skip

        log_prefix = f"[{self.job_config['job_name']}-UL {file_info['index']+1}]"
        file_path = file_info["path"]
        index = file_info["index"]
        
        final_caption = file_info["original_caption"]
        thumbnail_path = None
        video_attributes = None
        upload_success = False

        for attempt in range(self.retry_attempts):
            if self.stop_flag.is_set():
                return False
            try:
                # Generate thumbnail and metadata (only once)
                if file_info["mime_type"] and 'video' in file_info["mime_type"] and not thumbnail_path:
                    try:
                        vid_cap = cv2.VideoCapture(file_path)
                        success, image = vid_cap.read()
                        if success:
                            thumbnail_path = f"thumbnail_{index}.jpg"
                            cv2.imwrite(thumbnail_path, image)
                        vid_cap.release()

                        parser = createParser(file_path)
                        metadata = extractMetadata(parser)
                        if metadata:
                            duration = metadata.get('duration').total_seconds() if metadata.has('duration') else 0
                            width = metadata.get('width') if metadata.has('width') else 0
                            height = metadata.get('height') if metadata.has('height') else 0
                            video_attributes = [DocumentAttributeVideo(
                                duration=int(duration), w=width, h=height, supports_streaming=True
                            )]
                        if parser: parser.close()
                    except Exception as e:
                        self.log.warning(f"{log_prefix} Could not generate thumbnail/metadata: {e}")
                        thumbnail_path = None
                        video_attributes = None

                self.log.info(f"{log_prefix} Starting upload for: {os.path.basename(file_path)}")
                tracker = ProgressTracker(f"UL [{index+1}]")

                await self.client.send_file(
                    self.parsed_target_chat,
                    file_path,
                    reply_to=self.parsed_target_topic,
                    caption=final_caption,
                    thumb=thumbnail_path,
                    attributes=video_attributes,
                    progress_callback=tracker.callback
                )

                upload_success = True
                break # Success!

            except FloodWaitError as e:
                self.log.warning(f"{log_prefix} Flood wait error: {e}. Sleeping for {e.seconds + 5}s")
                await asyncio.sleep(e.seconds + 5)
            except Exception as e:
                self.log.error(f"{log_prefix} Error (Attempt {attempt+1}/{self.retry_attempts}): {e}")
                if attempt < self.retry_attempts - 1:
                    await asyncio.sleep(self.retry_sleep)
                else:
                    self.log.error(f"{log_prefix} Failed to upload after {self.retry_attempts} attempts.")
                    upload_success = False
        
        # --- Final cleanup for this file ---
        if upload_success and os.path.exists(file_path):
            os.remove(file_path)
        if thumbnail_path and os.path.exists(thumbnail_path):
            os.remove(thumbnail_path)

        return upload_success


# =============================================================================
# ★ 3. SESSION WORKER (Manages one TelegramClient) ★
# =============================================================================

async def run_session_worker(session_config):
    """
    Manages a single TelegramClient and runs all jobs assigned to it.
    Jobs are run *sequentially* (one after the other).
    """
    session_name = session_config['session_name']
    session_path = os.path.join(PERSISTENT_DATA_PATH, f"{session_name}.session")
    
    # Get API keys from environment
    api_id = os.environ.get(session_config['api_id_env_var'])
    api_hash = os.environ.get(session_config['api_hash_env_var'])

    if not all([api_id, api_hash]):
        log.error(f"[{session_name}] FATAL: API_ID or API_HASH not found in environment variables. Stopping this worker.")
        return

    log.info(f"[{session_name}] Initializing worker... Session file at: {session_path}")

    try:
        async with TelegramClient(session_path, api_id, api_hash) as client:
            me = await client.get_me()
            log.info(f"[{session_name}] Successfully logged in as: {me.first_name} (ID: {me.id})")
            
            # --- Job Loop ---
            # This worker will run its jobs one by one.
            for job_config in session_config['jobs']:
                job_name = job_config['job_name']
                job_logger = logging.getLogger(f"{session_name}.{job_name}")
                
                log.info(f"[{session_name}] Starting job: '{job_name}'")
                
                try:
                    worker = JobWorker(client, job_config, job_logger)
                    success = await worker.run()
                    
                    if success:
                        log.info(f"[{session_name}] Job '{job_name}' completed successfully.")
                        send_email(f"✅ Success: {job_name}", f"The Telegram job '{job_name}' finished successfully.")
                    else:
                        log.error(f"[{session_name}] Job '{job_name}' failed.")
                        send_email(f"❌ FAILED: {job_name}", f"The Telegram job '{job_name}' failed. Please check the server logs for details.")
                
                except Exception as e:
                    log.error(f"[{session_name}] CRITICAL unhandled error in job '{job_name}': {e}", exc_info=True)
                    send_email(f"🆘 CRITICAL: {job_name}", f"The job '{job_name}' crashed with an unhandled exception: {e}")
                
                log.info(f"[{session_name}] Moving to next job...")
                await asyncio.sleep(5) # Small buffer between jobs
    
    except Exception as e:
        log.error(f"[{session_name}] A fatal error occurred with the client: {e}", exc_info=True)
        send_email(f"🆘 CRITICAL: Session {session_name} Crashed", f"The entire worker for {session_name} crashed: {e}")
    
    log.info(f"[{session_name}] Worker has finished all its jobs and is shutting down.")


# =============================================================================
# ★ 4. MAIN MANAGER (Launches all Session Workers) ★
# =============================================================================

async def main():
    """
    Main entry point. Loads config and launches all session workers concurrently.
    """
    log.info("--- Starting Telegram Service Manager ---")

    # 1. Ensure persistent data directory exists
    try:
        os.makedirs(PERSISTENT_DATA_PATH, exist_ok=True)
        log.info(f"Using persistent data path: {PERSISTENT_DATA_PATH}")
    except Exception as e:
        log.error(f"FATAL: Could not create persistent data directory at {PERSISTENT_DATA_PATH}. Error: {e}")
        return

    # 2. Load Config
    global CONFIG, SMTP_SETTINGS
    try:
        with open('config.json', 'r') as f:
            CONFIG = json.load(f)
        SMTP_SETTINGS = CONFIG.get('smtp_settings', {})
        log.info("Successfully loaded config.json")
    except Exception as e:
        log.error(f"FATAL: Could not read config.json. Error: {e}")
        return

    sessions = CONFIG.get('sessions', [])
    if not sessions:
        log.warning("No sessions defined in config.json. Nothing to do.")
        return

    log.info(f"Found {len(sessions)} session(s) to run concurrently.")

    # 3. Create and run all session worker tasks
    tasks = []
    for session_config in sessions:
        tasks.append(run_session_worker(session_config))
    
    await asyncio.gather(*tasks)

    log.info("--- All session workers have completed. Service shutting down. ---")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Service stopped manually.")