"""
Logging Utilities
Provides standardized logging configuration for the data engineering platform.
"""

import os
import sys
import json
import logging
from datetime import datetime
from typing import Optional, Dict, Any
from logging.handlers import RotatingFileHandler


class JSONFormatter(logging.Formatter):
    """JSON formatter for structured logging."""
    
    def __init__(self, include_extra: bool = True):
        super().__init__()
        self.include_extra = include_extra
    
    def format(self, record: logging.LogRecord) -> str:
        """Format log record as JSON."""
        log_data = {
            'timestamp': datetime.utcnow().isoformat() + 'Z',
            'level': record.levelname,
            'logger': record.name,
            'message': record.getMessage(),
            'module': record.module,
            'function': record.funcName,
            'line': record.lineno
        }
        
        # Add exception info if present
        if record.exc_info:
            log_data['exception'] = self.formatException(record.exc_info)
        
        # Add extra fields if present
        if self.include_extra:
            extra_fields = {
                k: v for k, v in record.__dict__.items()
                if k not in (
                    'name', 'msg', 'args', 'created', 'filename', 'funcName',
                    'levelname', 'levelno', 'lineno', 'module', 'msecs',
                    'pathname', 'process', 'processName', 'relativeCreated',
                    'stack_info', 'exc_info', 'exc_text', 'thread', 'threadName',
                    'message'
                )
            }
            if extra_fields:
                log_data['extra'] = extra_fields
        
        return json.dumps(log_data, default=str)


class ColoredFormatter(logging.Formatter):
    """Colored formatter for console output."""
    
    COLORS = {
        'DEBUG': '\033[36m',     # Cyan
        'INFO': '\033[32m',      # Green
        'WARNING': '\033[33m',   # Yellow
        'ERROR': '\033[31m',     # Red
        'CRITICAL': '\033[35m',  # Magenta
    }
    RESET = '\033[0m'
    
    def __init__(self, fmt: str = None, datefmt: str = None):
        if fmt is None:
            fmt = '%(asctime)s | %(levelname)-8s | %(name)s | %(message)s'
        if datefmt is None:
            datefmt = '%Y-%m-%d %H:%M:%S'
        super().__init__(fmt, datefmt)
    
    def format(self, record: logging.LogRecord) -> str:
        """Format log record with colors."""
        color = self.COLORS.get(record.levelname, self.RESET)
        record.levelname = f"{color}{record.levelname}{self.RESET}"
        return super().format(record)


def setup_logger(
    name: str,
    level: str = None,
    log_file: Optional[str] = None,
    json_format: bool = False,
    max_bytes: int = 10 * 1024 * 1024,  # 10MB
    backup_count: int = 5
) -> logging.Logger:
    """
    Set up a configured logger.
    
    Args:
        name: Logger name
        level: Log level (default from env or INFO)
        log_file: Optional file path for file logging
        json_format: Use JSON formatting
        max_bytes: Max file size before rotation
        backup_count: Number of backup files to keep
        
    Returns:
        Configured logger
    """
    # Get log level from environment or default to INFO
    if level is None:
        level = os.getenv('LOG_LEVEL', 'INFO').upper()
    
    logger = logging.getLogger(name)
    logger.setLevel(getattr(logging, level, logging.INFO))
    
    # Clear existing handlers
    logger.handlers.clear()
    
    # Console handler
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(getattr(logging, level, logging.INFO))
    
    if json_format:
        console_handler.setFormatter(JSONFormatter())
    else:
        console_handler.setFormatter(ColoredFormatter())
    
    logger.addHandler(console_handler)
    
    # File handler if log_file specified
    if log_file:
        # Ensure directory exists
        log_dir = os.path.dirname(log_file)
        if log_dir:
            os.makedirs(log_dir, exist_ok=True)
        
        file_handler = RotatingFileHandler(
            log_file,
            maxBytes=max_bytes,
            backupCount=backup_count
        )
        file_handler.setLevel(getattr(logging, level, logging.INFO))
        file_handler.setFormatter(JSONFormatter())
        logger.addHandler(file_handler)
    
    # Prevent propagation to root logger
    logger.propagate = False
    
    return logger


class LogContext:
    """Context manager for adding extra fields to log records."""
    
    def __init__(self, logger: logging.Logger, **kwargs):
        """
        Initialize log context.
        
        Args:
            logger: Logger instance
            **kwargs: Extra fields to add to log records
        """
        self.logger = logger
        self.extra = kwargs
        self.original_factory = None
    
    def __enter__(self):
        """Enter context, add extra fields."""
        extra = self.extra
        self.original_factory = logging.getLogRecordFactory()
        
        def record_factory(*args, **kwargs):
            record = self.original_factory(*args, **kwargs)
            for key, value in extra.items():
                setattr(record, key, value)
            return record
        
        logging.setLogRecordFactory(record_factory)
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Exit context, restore original factory."""
        logging.setLogRecordFactory(self.original_factory)
        return False


def log_job_start(
    logger: logging.Logger,
    job_name: str,
    source: str,
    entity: str,
    **kwargs
) -> Dict[str, Any]:
    """
    Log job start with standard fields.
    
    Args:
        logger: Logger instance
        job_name: Name of the job
        source: Data source name
        entity: Entity being processed
        **kwargs: Additional fields
        
    Returns:
        Job context dictionary
    """
    context = {
        'job_name': job_name,
        'source': source,
        'entity': entity,
        'start_time': datetime.utcnow().isoformat(),
        **kwargs
    }
    
    logger.info(
        f"Starting job: {job_name}",
        extra={'job_context': context}
    )
    
    return context


def log_job_end(
    logger: logging.Logger,
    context: Dict[str, Any],
    records_processed: int = 0,
    status: str = "success",
    error: Optional[str] = None
):
    """
    Log job completion with standard fields.
    
    Args:
        logger: Logger instance
        context: Job context from log_job_start
        records_processed: Number of records processed
        status: Job status (success/failure)
        error: Error message if failed
    """
    end_time = datetime.utcnow()
    start_time = datetime.fromisoformat(context['start_time'])
    duration = (end_time - start_time).total_seconds()
    
    result = {
        **context,
        'end_time': end_time.isoformat(),
        'duration_seconds': duration,
        'records_processed': records_processed,
        'status': status
    }
    
    if error:
        result['error'] = error
    
    log_method = logger.info if status == "success" else logger.error
    log_method(
        f"Job completed: {context['job_name']} - {status} ({records_processed} records in {duration:.2f}s)",
        extra={'job_result': result}
    )


# Default logger for the package
default_logger = setup_logger('dwh')
