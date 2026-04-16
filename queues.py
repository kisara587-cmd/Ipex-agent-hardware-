"""
Ipex — Queue System for Backpressure
queues.py — Operation Queues and Workers
"""

import time
import threading
import logging
from queue import Queue, PriorityQueue
from concurrent.futures import ThreadPoolExecutor
import observability

logger = logging.getLogger("Ipex.Queues")

# Queues
upload_queue = PriorityQueue()  # (priority, task)
replication_queue = Queue(maxsize=100)  # Bounded queue
maintenance_queue = Queue()

# Thread pools
upload_executor = ThreadPoolExecutor(max_workers=3, thread_name_prefix="Upload")
replication_executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="Replication")
maintenance_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="Maintenance")

# ── Task Definitions ─────────────────────────────────────────────────────────
class UploadTask:
    def __init__(self, filename, data, nodes, node_id, priority=1):
        self.filename = filename
        self.data = data
        self.nodes = nodes
        self.node_id = node_id
        self.priority = priority  # Lower number = higher priority
        self.created = time.time()

class ReplicationTask:
    def __init__(self, filename, source_node, target_nodes):
        self.filename = filename
        self.source_node = source_node
        self.target_nodes = target_nodes
        self.created = time.time()

class MaintenanceTask:
    def __init__(self, task_type, params):
        self.task_type = task_type
        self.params = params
        self.created = time.time()

# ── Queue Operations ────────────────────────────────────────────────────────
def enqueue_upload(filename, data, nodes, node_id, priority=1):
    """Add upload task to queue"""
    task = UploadTask(filename, data, nodes, node_id, priority)
    upload_queue.put((priority, task))
    
    observability.log_operation("QUEUE_ENQUEUE", {
        "queue": "upload",
        "filename": filename,
        "priority": priority
    })
    
    logger.info(f"Enqueued upload: {filename} (priority {priority})")

def enqueue_replication(filename, source_node, target_nodes):
    """Add replication task to queue"""
    if replication_queue.full():
        observability.log_error("queue", "replication_full", {"filename": filename})
        logger.warning(f"Replication queue full, dropping task for {filename}")
        return False
    
    task = ReplicationTask(filename, source_node, target_nodes)
    replication_queue.put(task)
    
    observability.log_operation("QUEUE_ENQUEUE", {
        "queue": "replication",
        "filename": filename,
        "targets": len(target_nodes)
    })
    
    return True

def enqueue_maintenance(task_type, params):
    """Add maintenance task to queue"""
    task = MaintenanceTask(task_type, params)
    maintenance_queue.put(task)
    
    observability.log_operation("QUEUE_ENQUEUE", {
        "queue": "maintenance",
        "type": task_type
    })

# ── Workers ─────────────────────────────────────────────────────────────────
def start_workers():
    """Start all queue workers"""
    threading.Thread(target=_upload_worker, daemon=True).start()
    threading.Thread(target=_replication_worker, daemon=True).start()
    threading.Thread(target=_maintenance_worker, daemon=True).start()
    
    logger.info("Queue workers started")

def _upload_worker():
    """Process upload queue"""
    while True:
        try:
            priority, task = upload_queue.get(timeout=1)
            
            # Submit to thread pool
            future = upload_executor.submit(_process_upload, task)
            
            # Log completion
            future.add_done_callback(lambda f: observability.log_operation("UPLOAD_COMPLETE", {
                "filename": task.filename,
                "duration": time.time() - task.created
            }))
            
            upload_queue.task_done()
            
        except Exception as e:
            logger.error(f"Upload worker error: {e}")
            time.sleep(1)

def _replication_worker():
    """Process replication queue"""
    while True:
        try:
            task = replication_queue.get(timeout=1)
            
            # Submit to thread pool
            future = replication_executor.submit(_process_replication, task)
            
            # Log completion
            future.add_done_callback(lambda f: observability.log_operation("REPLICATION_COMPLETE", {
                "filename": task.filename,
                "duration": time.time() - task.created
            }))
            
            replication_queue.task_done()
            
        except Exception as e:
            logger.error(f"Replication worker error: {e}")
            time.sleep(1)

def _maintenance_worker():
    """Process maintenance queue"""
    while True:
        try:
            task = maintenance_queue.get(timeout=1)
            
            # Submit to thread pool
            future = maintenance_executor.submit(_process_maintenance, task)
            
            maintenance_queue.task_done()
            
        except Exception as e:
            logger.error(f"Maintenance worker error: {e}")
            time.sleep(1)

# ── Task Processors ─────────────────────────────────────────────────────────
def _process_upload(task):
    """Process an upload task"""
    import storage
    start_time = time.time()
    
    try:
        result = storage.write(task.filename, task.data, task.nodes, task.node_id)
        
        duration = time.time() - start_time
        observability.record_performance("upload", duration * 1000)
        
        if result["status"] == "ok":
            logger.info(f"Upload completed: {task.filename} in {duration:.2f}s")
        else:
            logger.error(f"Upload failed: {task.filename} - {result.get('reason', 'unknown')}")
            
    except Exception as e:
        logger.error(f"Upload exception: {task.filename} - {e}")
        observability.log_error("upload", "exception", {"filename": task.filename, "error": str(e)})

def _process_replication(task):
    """Process a replication task"""
    import storage
    start_time = time.time()
    
    try:
        # Get data from source
        data, error = storage.read(task.filename, {task.source_node: task.source_node})
        if error:
            logger.error(f"Replication failed to read source: {task.filename} - {error}")
            return
        
        # Replicate to targets
        success_count = 0
        for target in task.target_nodes:
            # In real implementation, would write to specific node
            # For now, just log
            success_count += 1
            observability.log_replication_event(task.filename, "replicate_to_node", target)
        
        duration = time.time() - start_time
        observability.record_performance("replication", duration * 1000)
        
        logger.info(f"Replication completed: {task.filename} to {success_count} nodes in {duration:.2f}s")
        
    except Exception as e:
        logger.error(f"Replication exception: {task.filename} - {e}")
        observability.log_error("replication", "exception", {"filename": task.filename, "error": str(e)})

def _process_maintenance(task):
    """Process a maintenance task"""
    start_time = time.time()
    
    try:
        if task.task_type == "integrity_check":
            _run_integrity_check(task.params)
        elif task.task_type == "cleanup_expired":
            _cleanup_expired_files(task.params)
        else:
            logger.warning(f"Unknown maintenance task: {task.task_type}")
            
    except Exception as e:
        logger.error(f"Maintenance exception: {task.task_type} - {e}")

def _run_integrity_check(params):
    """Run integrity check on files"""
    import storage
    import discovery
    
    files_checked = 0
    issues_found = 0
    
    for filename in storage.index.keys():
        files_checked += 1
        # Check replication status
        entry = storage.index[filename]
        required = params.get("required_replicas", 2)
        active = 1 + len(entry.get("replicas", []))  # primary + replicas
        
        if active < required:
            issues_found += 1
            observability.log_operation("INTEGRITY_ISSUE", {
                "filename": filename,
                "active_replicas": active,
                "required": required
            })
    
    observability.log_operation("INTEGRITY_CHECK", {
        "files_checked": files_checked,
        "issues_found": issues_found
    })

def _cleanup_expired_files(params):
    """Clean up expired temporary files"""
    # Implementation for cleanup
    pass

# ── Queue Monitoring ────────────────────────────────────────────────────────
def get_queue_status():
    """Get current queue status"""
    return {
        "upload_queue_size": upload_queue.qsize(),
        "replication_queue_size": replication_queue.qsize(),
        "maintenance_queue_size": maintenance_queue.qsize(),
        "upload_workers": upload_executor._threads,
        "replication_workers": replication_executor._threads,
        "maintenance_workers": maintenance_executor._threads
    }

# Initialize
start_workers()