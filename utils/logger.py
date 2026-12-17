import atexit
import logging
import os
import queue
import sys
from logging.handlers import RotatingFileHandler, QueueHandler, QueueListener


def get_logger(name: str, level: str = "INFO") -> logging.Logger:
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger

    logger.setLevel(getattr(logging, level.upper(), logging.INFO))

    # Console handler
    console = logging.StreamHandler(sys.stdout)
    console.setLevel(logging.DEBUG)
    console.setFormatter(logging.Formatter(
        fmt="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    ))

    # Rotating file handler
    handlers = [console]
    log_dir = os.environ.get("LOG_DIR", "logs")
    try:
        os.makedirs(log_dir, exist_ok=True)
        log_path = os.path.join(log_dir, "collector.log")
        file_handler = RotatingFileHandler(
            log_path,
            maxBytes=50 * 1024 * 1024,  # 50 MB
            backupCount=5,
            encoding="utf-8",
        )
        file_handler.setLevel(logging.DEBUG)
        file_handler.setFormatter(logging.Formatter(
            fmt="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        ))
        handlers.append(file_handler)
    except OSError:
        # Log dir not writable (e.g. Docker read-only mount) — skip file handler
        pass

    # r17(2026-09-20): 异步日志（护栏#1）。发送方只做 queue.put（微秒级），
    # stdout/磁盘写由独立监听线程执行——docker json-file 驱动背压时
    # 不再阻塞调用线程（原先 print 卡住会冻结全部 WS 事件循环）。
    # LOG_ASYNC=0 可回退同步行为。
    if os.environ.get("LOG_ASYNC", "1") != "0":
        log_queue: "queue.SimpleQueue" = queue.SimpleQueue()
        queue_handler = QueueHandler(log_queue)
        listener = QueueListener(
            log_queue, *handlers, respect_handler_level=True,
        )
        listener.start()
        atexit.register(listener.stop)
        logger.addHandler(queue_handler)
    else:
        for h in handlers:
            logger.addHandler(h)

    return logger
